package config

import (
	"os"
	"strconv"
	"strings"
	"sync"
)

// Config 网关全局配置
type Config struct {
	ListenAddr       string   // 网关监听地址
	EtcdEndpoints    []string // etcd地址列表
	EtcdUsername     string   // etcd用户名
	EtcdPassword     string   // etcd密码
	EtcdCaFile       string   // CA 证书路径，用于校验服务端；为空则用系统根证书
	EtcdCertFile     string   // 客户端证书与私钥路径，成对配置即启用 mTLS
	EtcdKeyFile      string   // 客户端证书与私钥路径，成对配置即启用 mTLS
	EtcdServerName   string   // 可选，覆盖证书校验使用的域名（endpoint 是 IP 时用）
	WebhookSecret    string   // Webhook签名密钥
	RedisAddr        string   // Redis地址
	RedisPassword    string   // Redis密码
	RedisDB          int      // Redis库号
	IDLRepoURL       string   // IDL仓库Git地址
	IDLRepoBranch    string   // IDL仓库分支
	IDLLocalPath     string   // IDL本地存储路径
	GitAuthUser      string   // token方式随便填字符串，比如"git"
	GitAuthPassword  string   // 填PAT token或者账号密码
	GitSSHUser       string   // SSH用户名，默认git
	GitSSHKeyPath    string   // SSH私钥文件路径
	GitSSHPassphrase string   // SSH私钥口令
	IDLUpdateChannel string   // IDL热更新发布订阅频道名
	SSERedisChannel  string   // SSE 推送发布订阅频道名
}

// DefaultIDLUpdateChannel IDL热更新默认发布订阅频道
const DefaultIDLUpdateChannel = "gateway:idl:update"

// DefaultSSERedisChannel SSE 推送默认发布订阅频道
const DefaultSSERedisChannel = "gateway:sse:push"

var GlobalConfig *Config

// LoadConfig 从环境变量加载配置
func LoadConfig() *Config {
	GlobalConfig = &Config{
		ListenAddr:       getEnv("LISTEN_ADDR", ":8888"),
		EtcdEndpoints:    strings.Split(getEnv("ETCD_ENDPOINTS", "etcd:2379"), ","),
		EtcdUsername:     getEnv("ETCD_USERNAME", ""),
		EtcdPassword:     getEnv("ETCD_PASSWORD", ""),
		EtcdCaFile:       getEnv("ETCD_CA_FILE", ""),
		EtcdCertFile:     getEnv("ETCD_CERT_FILE", ""),
		EtcdKeyFile:      getEnv("ETCD_KEY_FILE", ""),
		EtcdServerName:   getEnv("ETCD_SERVER_NAME", ""),
		IDLRepoURL:       getEnv("IDL_REPO_URL", ""),
		IDLRepoBranch:    getEnv("IDL_REPO_BRANCH", ""),
		IDLLocalPath:     getEnv("IDL_LOCAL_PATH", "idl"),
		WebhookSecret:    getEnv("WEBHOOK_SECRET", ""),
		RedisAddr:        getEnv("REDIS_ADDR", "redis:6379"),
		RedisPassword:    getEnv("REDIS_PASSWORD", ""),
		RedisDB:          getEnvInt("REDIS_DB", 0),
		GitAuthUser:      getEnv("GIT_AUTH_USER", ""),
		GitAuthPassword:  getEnv("GIT_AUTH_PASSWORD", ""),
		GitSSHUser:       getEnv("GIT_SSH_USER", ""),
		GitSSHKeyPath:    getEnv("GIT_SSH_PRIVATE_KEY_PATH", ""),
		GitSSHPassphrase: getEnv("GIT_SSH_PRIVATE_KEY_PASSPHRASE", ""),
		IDLUpdateChannel: getEnv("IDL_UPDATE_CHANNEL", DefaultIDLUpdateChannel),
		SSERedisChannel:  getEnv("SSE_REDIS_CHANNEL", DefaultSSERedisChannel),
	}
	return GlobalConfig
}

func getEnv(key, defaultValue string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultValue
}

func getEnvInt(key string, defaultValue int) int {
	if key == "" {
		return defaultValue
	}
	if v := os.Getenv(key); v != "" {
		if iv, err := strconv.Atoi(v); err == nil {
			return iv
		}
	}
	return defaultValue
}

// RouteTarget 路由目标
type RouteTarget struct {
	ServiceKey string // 服务标识
	RPCMethod  string // RPC方法名
}

var (
	routeTable = make(map[string]RouteTarget)
	routeMu    sync.RWMutex
)

// ReplaceRouteTable 原子替换路由表（热更新专用）
func ReplaceRouteTable(newTable map[string]RouteTarget) {
	routeMu.Lock()
	defer routeMu.Unlock()
	routeTable = newTable
}

// MatchRoute 匹配路由目标
func MatchRoute(fullPath string) (RouteTarget, bool) {
	routeMu.RLock()
	defer routeMu.RUnlock()
	target, ok := routeTable[fullPath]
	return target, ok
}

// RouteRule 单条路由规则
type RouteRule struct {
	Path       string `yaml:"path"`
	Method     string `yaml:"method"`
	HTTPMethod string `yaml:"http_method"`
}

// ServerConfig 单个服务配置
type ServerConfig struct {
	ServiceName string      `yaml:"service_name"`
	IDLPath     string      `yaml:"idl_path"`
	Routes      []RouteRule `yaml:"routes"`
}

// ServersConfig 服务配置根
type ServersConfig struct {
	Servers map[string]ServerConfig `yaml:"servers"`
}

type WhitePathConfig struct {
	WhitePaths []string `yaml:"white_path"`
}
