package idlmanager

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/bytedance/gopkg/util/logger"
	"github.com/cloudwego/kitex/client"
	"github.com/cloudwego/kitex/client/genericclient"
	"github.com/cloudwego/kitex/pkg/generic"
	"github.com/cloudwego/kitex/pkg/transmeta"
	"github.com/cloudwego/kitex/transport"
	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	gittransport "github.com/go-git/go-git/v5/plumbing/transport"
	githttp "github.com/go-git/go-git/v5/plumbing/transport/http"
	gitssh "github.com/go-git/go-git/v5/plumbing/transport/ssh"
	"github.com/google/uuid"
	etcd "github.com/kitex-contrib/registry-etcd"
	"github.com/kouleen/gateway/internal/config"
	gen "github.com/kouleen/gateway/internal/generic"
	"github.com/kouleen/gateway/internal/middleware"
	"golang.org/x/sync/singleflight"
	"gopkg.in/yaml.v3"
)

// Manager IDL仓库管理器
type Manager struct {
	cfg     *config.Config
	gitRepo *git.Repository
	mu      sync.Mutex
}

// instanceID 本实例唯一标识，发布订阅时用于跳过自己发出的消息
var instanceID = uuid.NewString()

// InstanceID 返回当前实例ID
func InstanceID() string {
	return instanceID
}

var (
	manager     *Manager
	once        sync.Once
	updateGroup singleflight.Group

	newSSHAgentAuth = func(user string) (gittransport.AuthMethod, error) {
		return gitssh.NewSSHAgentAuth(user)
	}
	newSSHAuthByFile = func(user, pemFile, password string) (gittransport.AuthMethod, error) {
		return gitssh.NewPublicKeysFromFile(user, pemFile, password)
	}
	userHomeDir = os.UserHomeDir
)

// InitManager 初始化单例
func InitManager(cfg *config.Config) *Manager {
	once.Do(func() {
		gen.InitPool()
		manager = &Manager{cfg: cfg}

		// 初始化本地仓库
		if err := manager.initRepo(); err != nil {
			log.Fatalf("init IDL repo failed: %v", err)
		}

		// 首次加载所有客户端和路由
		if err := manager.reloadAll(); err != nil {
			log.Fatalf("first load failed: %v", err)
		}

		// 订阅热更新事件：多实例部署时，接收其他副本Webhook触发的更新通知
		go manager.subscribeUpdate(context.Background())

		logger.Infof("IDL manager initialized successfully")
	})
	return manager
}

// 返回nil代表公开仓库不需要认证
func (m *Manager) getGitAuth() (gittransport.AuthMethod, error) {
	if isSSHRepoURL(m.cfg.IDLRepoURL) {
		return buildSSHAuth(m.cfg)
	}

	if m.cfg.GitAuthPassword == "" {
		return nil, nil
	}
	return &githttp.BasicAuth{
		Username: firstNonEmpty(m.cfg.GitAuthUser, gitssh.DefaultUsername),
		Password: m.cfg.GitAuthPassword,
	}, nil
}

// initRepo 初始化仓库入口：存在则更新，不存在则克隆；仓库损坏时自动重建
func (m *Manager) initRepo() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	path := m.cfg.IDLLocalPath
	stat, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			logger.Infof("local IDL repo not found, shallow clone start")
			return m.cloneRaw()
		}
		return fmt.Errorf("stat repo path failed: %w", err)
	}
	// 路径存在但不是文件夹，异常，强制重建
	if !stat.IsDir() {
		logger.Warnf("repo path is not directory, cleanup and re-clone")
		if err := os.RemoveAll(path); err != nil {
			return err
		}
		m.gitRepo = nil
		return m.cloneRaw()
	}

	// 目录存在，打开仓库
	repo, err := git.PlainOpen(path)
	if err != nil {
		logger.Warnf("open local repo failed, cleanup and re-clone, err=%v", err)
		if err := os.RemoveAll(path); err != nil {
			return err
		}
		m.gitRepo = nil
		return m.cloneRaw()
	}
	m.gitRepo = repo

	// 执行 fetch + hard reset 替代 pull
	return m.fetchAndResetRaw()
}

// cloneRaw 内部裸克隆，不加锁（上层initRepo已经加锁）
func (m *Manager) cloneRaw() error {
	auth, err := m.getGitAuth()
	if err != nil {
		return err
	}

	repo, err := git.PlainClone(m.cfg.IDLLocalPath, false, &git.CloneOptions{
		URL:           m.cfg.IDLRepoURL,
		ReferenceName: plumbing.NewBranchReferenceName(m.cfg.IDLRepoBranch),
		Depth:         1, // 浅克隆，仅拉最新commit
		Auth:          auth,
		Progress:      os.Stdout,
	})
	if err != nil {
		return fmt.Errorf("git clone failed: %w", err)
	}
	m.gitRepo = repo
	logger.Infof("shallow clone success")
	return nil
}

// fetchAndResetRaw 裸更新逻辑，上层已加锁；兼容浅仓库，不再使用Pull
func (m *Manager) fetchAndResetRaw() error {
	repo := m.gitRepo
	remote, err := repo.Remote("origin")
	if err != nil {
		return fmt.Errorf("get remote origin failed: %w", err)
	}

	// 浅克隆必须设置 Depth:1，否则fetch拿不到新提交
	auth, authErr := m.getGitAuth()
	if authErr != nil {
		return authErr
	}

	fetchOpts := &git.FetchOptions{
		Depth:    1,
		Auth:     auth,
		Progress: os.Stdout,
	}
	fetchErr := remote.Fetch(fetchOpts)
	if fetchErr != nil {
		if errors.Is(fetchErr, git.NoErrAlreadyUpToDate) {
			logger.Infof("IDL repo already up‑to‑date")
			return nil
		}
		errMsg := fetchErr.Error()
		// 对象缺失，触发强制重建
		if strings.Contains(errMsg, "object not found") {
			logger.Warnf("git object missing, force re-clone")
			if err := os.RemoveAll(m.cfg.IDLLocalPath); err != nil {
				return err
			}
			m.gitRepo = nil
			return m.cloneRaw()
		}
		return fmt.Errorf("fetch remote failed: %w", fetchErr)
	}

	// 获取远程分支引用 origin/xxx
	remoteRefName := plumbing.NewRemoteReferenceName("origin", m.cfg.IDLRepoBranch)
	remoteRef, err := repo.Reference(remoteRefName, true)
	if err != nil {
		return fmt.Errorf("get remote ref %s failed: %w", remoteRefName, err)
	}

	wt, err := repo.Worktree()
	if err != nil {
		return fmt.Errorf("get worktree failed: %w", err)
	}

	// HardReset：无条件覆盖本地，对齐远程HEAD，不会出现non‑fast-forward
	err = wt.Reset(&git.ResetOptions{
		Commit: remoteRef.Hash(),
		Mode:   git.HardReset,
	})
	if err != nil {
		return fmt.Errorf("hard reset to %s failed: %w", remoteRef.Hash().String(), err)
	}
	logger.Infof("fetch & hard reset success, latest commit=%s", remoteRef.Hash().String())
	return nil
}

func buildSSHAuth(cfg *config.Config) (gittransport.AuthMethod, error) {
	user := deriveSSHUser(cfg.IDLRepoURL, cfg.GitSSHUser)
	var loadErrs []string

	for _, keyPath := range sshKeyCandidates(cfg.GitSSHKeyPath) {
		auth, err := newSSHAuthByFile(user, keyPath, cfg.GitSSHPassphrase)
		if err == nil {
			return auth, nil
		}
		loadErrs = append(loadErrs, fmt.Sprintf("%s: %v", keyPath, err))
	}

	auth, err := newSSHAgentAuth(user)
	if err == nil {
		return auth, nil
	}

	if len(loadErrs) > 0 {
		return nil, fmt.Errorf("build SSH auth failed, key errors=%s, ssh-agent error=%w", strings.Join(loadErrs, "; "), err)
	}
	return nil, fmt.Errorf("SSH repo requires available credentials, set GIT_SSH_PRIVATE_KEY_PATH or mount ~/.ssh and expose ssh-agent: %w", err)
}

func isSSHRepoURL(repoURL string) bool {
	return strings.HasPrefix(repoURL, "git@") || strings.HasPrefix(repoURL, "ssh://")
}

func deriveSSHUser(repoURL, override string) string {
	if override != "" {
		return override
	}
	if strings.HasPrefix(repoURL, "ssh://") {
		if parsed, err := url.Parse(repoURL); err == nil && parsed.User != nil {
			if user := parsed.User.Username(); user != "" {
				return user
			}
		}
	}
	if at := strings.Index(repoURL, "@"); at > 0 {
		return repoURL[:at]
	}
	return gitssh.DefaultUsername
}

func sshKeyCandidates(explicitPath string) []string {
	if explicitPath != "" {
		return []string{explicitPath}
	}

	home, err := userHomeDir()
	if err != nil || home == "" {
		return nil
	}

	var candidates []string
	for _, name := range []string{"id_ed25519", "id_rsa", "id_ecdsa"} {
		path := filepath.Join(home, ".ssh", name)
		if stat, err := os.Stat(path); err == nil && !stat.IsDir() {
			candidates = append(candidates, path)
		}
	}
	return candidates
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

// PullRepo 对外暴露的更新方法（定时轮询调用）
func (m *Manager) PullRepo() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.gitRepo == nil {
		return m.initRepo()
	}
	return m.fetchAndResetRaw()
}

// ForceReClone 强制清理并重新克隆（故障恢复用）
func (m *Manager) ForceReClone() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	logger.Warnf("force re-clone IDL repo")
	if err := os.RemoveAll(m.cfg.IDLLocalPath); err != nil {
		return err
	}
	m.gitRepo = nil
	return m.cloneRaw()
}

// reloadAll 重新加载所有客户端和路由
func (m *Manager) reloadAll() error {
	servicesDir := filepath.Join(m.cfg.IDLLocalPath, "/gateway/services")
	pattern := filepath.Join(servicesDir, "*service.yml")
	matches, err := filepath.Glob(pattern)
	if err != nil {
		return fmt.Errorf("glob service files failed: %w", err)
	}
	if len(matches) == 0 {
		return fmt.Errorf("no service yaml file found in %s", servicesDir)
	}
	var svcCfg config.ServersConfig
	for _, servicePath := range matches {
		serviceData, err := os.ReadFile(servicePath)
		if err != nil {
			return fmt.Errorf("read services file %s failed: %w", servicePath, err)
		}
		if err = yaml.Unmarshal(serviceData, &svcCfg); err != nil {
			return fmt.Errorf("parse services.yaml failed: %w", err)
		}
	}
	// 1. 读取配置文件
	//servicesPath := filepath.Join(m.cfg.IDLLocalPath, "/gateway/services.yaml")
	//servicesData, err := os.ReadFile(servicesPath)
	//if err != nil {
	//	return fmt.Errorf("read services.yaml failed: %w", err)
	//}
	//
	//if err = yaml.Unmarshal(servicesData, &svcCfg); err != nil {
	//	return fmt.Errorf("parse services.yaml failed: %w", err)
	//}

	whitePath := filepath.Join(m.cfg.IDLLocalPath, "/gateway/white-path.yaml")
	whiteData, err := os.ReadFile(whitePath)
	if err != nil {
		return fmt.Errorf("read white-path.yaml failed: %w", err)
	}

	var pathCfg config.WhitePathConfig
	if err := yaml.Unmarshal(whiteData, &pathCfg); err != nil {
		return fmt.Errorf("parse white-path.yaml failed: %w", err)
	}

	middleware.ReplaceWhitelistPaths(pathCfg.WhitePaths)

	// 2. 复用etcd解析器
	resolver, err := etcd.NewEtcdResolver(m.cfg.EtcdEndpoints, etcdOpts(m.cfg)...)
	if err != nil {
		return fmt.Errorf("init etcd resolver failed: %w", err)
	}

	// 3. 批量构建新客户端
	newPool := &sync.Map{}
	newRouteTable := make(map[string]config.RouteTarget)

	for key, svc := range svcCfg.Servers {
		idlFullPath := filepath.Join(m.cfg.IDLLocalPath, svc.IDLPath)

		// 加载IDL
		provider, err := generic.NewThriftFileProvider(idlFullPath)
		if err != nil {
			return fmt.Errorf("load IDL [%s] failed: %w", key, err)
		}

		// Map泛化器，支持map入参
		thriftGeneric, err := generic.MapThriftGeneric(provider)
		if err != nil {
			return fmt.Errorf("create generic [%s] failed: %w", key, err)
		}

		// 构建泛化客户端
		cli, err := genericclient.NewClient(
			svc.ServiceName,
			thriftGeneric,
			client.WithResolver(resolver),
			client.WithTransportProtocol(transport.TTHeaderFramed),
			client.WithMetaHandler(transmeta.ClientTTHeaderHandler),
			client.WithRPCTimeout(10*time.Second),
		)
		if err != nil {
			return fmt.Errorf("build client [%s] failed: %w", key, err)
		}

		newPool.Store(key, cli)

		// 构建路由映射  POST:/api/user/login
		for _, route := range svc.Routes {
			newRouteTable[route.HTTPMethod+":"+route.Path] = config.RouteTarget{
				ServiceKey: key,
				RPCMethod:  route.Method,
			}
		}

		logger.Infof("service [%s] loaded, routes: %d", key, len(svc.Routes))
	}

	// 4. 全部成功后原子替换
	gen.ReplacePool(newPool)
	config.ReplaceRouteTable(newRouteTable)

	logger.Infof("reload completed, total services: %d, total routes: %d", len(svcCfg.Servers), len(newRouteTable))
	return nil
}

// etcdOpts 汇总 etcd 客户端选项（鉴权 + TLS），server 注册与 client 解析共用。
func etcdOpts(cfg *config.Config) []etcd.Option {
	opts := etcdAuthOpts(cfg.EtcdUsername, cfg.EtcdPassword)
	if o := etcdTLSOpt(cfg.EtcdCaFile, cfg.EtcdCertFile, cfg.EtcdKeyFile, cfg.EtcdServerName); o != nil {
		opts = append(opts, o)
	}
	return opts
}

// etcdAuthOpts 返回 etcd 鉴权选项：
// ETCD_USERNAME、ETCD_PASSWORD 同时非空时启用用户名密码鉴权；
// 都为空时走匿名连接（对端未开启鉴权）；只配其中一个直接报错，避免静默降级成匿名。
func etcdAuthOpts(username, password string) []etcd.Option {
	switch {
	case username == "" && password == "":
		return nil
	case username == "" || password == "":
		log.Fatal("ETCD_USERNAME and ETCD_PASSWORD must be set together")
	}
	return []etcd.Option{etcd.WithAuthOpt(username, password)}
}

// etcdTLSOpt 按环境变量构建 etcd TLS 选项：
//   - ETCD_TLS_CA：CA 证书路径，用于校验服务端；为空则用系统根证书
//   - ETCD_TLS_CERT / ETCD_TLS_KEY：客户端证书与私钥路径，成对配置即启用 mTLS
//   - ETCD_TLS_SERVER_NAME：可选，覆盖证书校验使用的域名（endpoint 是 IP 时用）
//
// CA、CERT、KEY 全为空时返回 nil，走明文连接。
// 不复用 registry-etcd 的 WithTLSOpt，因为它强制要求客户端证书，单向上 TLS 会静默跳过。
func etcdTLSOpt(caFile, certFile, keyFile, serverName string) etcd.Option {
	if caFile == "" && certFile == "" && keyFile == "" {
		return nil
	}
	if (certFile == "") != (keyFile == "") {
		log.Fatal("ETCD_TLS_CERT and ETCD_TLS_KEY must be set together")
	}

	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: serverName,
	}
	if caFile != "" {
		caPEM, err := os.ReadFile(caFile)
		if err != nil {
			log.Fatalf("read etcd tls ca failed: %v", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			log.Fatalf("parse etcd tls ca failed: %s", caFile)
		}
		tlsCfg.RootCAs = pool
	}
	if certFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			log.Fatalf("load etcd tls cert failed: %v", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	return func(cfg *etcd.Config) {
		cfg.EtcdConfig.TLS = tlsCfg
	}
}

// TriggerUpdate 触发更新（带并发防护）
func (m *Manager) TriggerUpdate() error {
	_, err, _ := updateGroup.Do("idl-update", func() (interface{}, error) {
		logger.Infof("start IDL update process")
		if err := m.PullRepo(); err != nil {
			logger.Errorf("pull repo failed: %v", err)
			return nil, err
		}
		if err := m.reloadAll(); err != nil {
			logger.Errorf("reload failed: %v, keep old version", err)
			return nil, err
		}
		logger.Infof("IDL update completed")
		return nil, nil
	})
	return err
}

// subscribeUpdate 订阅IDL热更新频道，收到其他实例发布的事件后触发本地更新；
// 订阅连接由go-redis自动重连，Channel()关闭后本协程退出
func (m *Manager) subscribeUpdate(ctx context.Context) {
	channel := m.cfg.IDLUpdateChannel
	pubSub, err := middleware.Subscribe(ctx, channel)
	if err != nil {
		logger.Errorf("subscribe channel %s failed: %v", channel, err)
		return
	}
	defer pubSub.Close()

	for msg := range pubSub.Channel() {
		var event middleware.UpdateEvent
		if err := json.Unmarshal([]byte(msg.Payload), &event); err != nil {
			logger.Warnf("unmarshal update event failed: %v, payload=%s", err, msg.Payload)
			continue
		}
		// 跳过自己发布的消息，避免重复reload
		if event.InstanceID == "" || event.InstanceID == instanceID {
			continue
		}
		logger.Infof("received IDL update event from instance=%s", event.InstanceID)
		if err := m.TriggerUpdate(); err != nil {
			logger.Errorf("subscribed IDL update failed: %v", err)
		}
	}
	logger.Warnf("IDL update subscription on channel %s exited", channel)
}

// GetManager 获取全局实例
func GetManager() *Manager {
	return manager
}
