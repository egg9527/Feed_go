// Package observability 提供系统可观测性相关功能。
// 该包目前实现了 pprof 性能剖析服务器，用于运行时性能分析和问题排查。
package observability

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/pprof"
	"time"
)

// PprofServer pprof 性能剖析服务器封装。
// 用于在独立端口上提供 Go 运行时性能剖析接口，便于线上问题排查。
//
// 字段：
//   - name: 服务器名称，用于日志标识
//   - server: 底层 HTTP 服务器实例
//   - shutdownTimeout: 优雅关闭的超时时间
type PprofServer struct {
	name            string
	server          *http.Server
	shutdownTimeout time.Duration
}

// NewPprofMux 创建并配置 pprof 的 HTTP 多路复用器。
// 注册所有标准的 pprof 调试端点。
//
// 返回值：
//   - *http.ServeMux: 配置好的 pprof 路由复用器
func NewPprofMux() *http.ServeMux {
	mux := http.NewServeMux()
	// pprof 索引页，列出所有可用的剖析类型
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	// 命令行参数剖析
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	// CPU 剖析（需指定秒数）
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	// 符号表查找
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	// 执行跟踪（需指定秒数）
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	return mux
}

// NewPprofServer 创建并启动一个 pprof 性能剖析服务器。
// 服务器在独立的 goroutine 中运行，不会阻塞调用者。
//
// 参数：
//   - name: 服务器名称，用于日志输出
//   - enabled: 是否启用 pprof 服务器
//   - addr: 监听地址，格式如 "localhost:6060" 或 ":6060"
//
// 返回值：
//   - *PprofServer: pprof 服务器实例，可用于后续关闭
//   - error: 启动失败时返回的错误
func NewPprofServer(name string, enabled bool, addr string) (*PprofServer, error) {
	// 未启用或地址为空，不创建服务器
	if !enabled || addr == "" {
		return nil, nil
	}

	// 预先监听端口，确保地址可用
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("failed to start %s pprof server on %s: %w", name, addr, err)
	}

	// 创建 pprof 服务器实例
	pprofServer := &PprofServer{
		name:            name,
		shutdownTimeout: 3 * time.Second,
	}
	pprofServer.server = &http.Server{
		Addr:              addr,
		Handler:           NewPprofMux(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	// 在后台 goroutine 中启动服务器
	go func() {
		log.Printf("%s pprof listening on %s", name, addr)
		if err := pprofServer.server.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("%s pprof server error: %v", name, err)
		}
	}()

	return pprofServer, nil
}

// Shutdown 优雅关闭 HTTP 服务器。
//
// 参数：
//   - ctx: 关闭超时上下文
//   - srv: HTTP 服务器实例，为 nil 时直接返回 nil
//
// 返回值：
//   - error: 关闭失败时返回的错误
func Shutdown(ctx context.Context, srv *http.Server) error {
	if srv == nil {
		return nil
	}
	return srv.Shutdown(ctx)
}

// Close 关闭 pprof 服务器。
// 使用配置的超时时间进行优雅关闭。
//
// 返回值：
//   - error: 关闭失败时返回的错误
func (s *PprofServer) Close() error {
	// 空指针直接返回
	if s == nil {
		return nil
	}

	// 创建带超时的关闭上下文
	shutdownCtx, cancel := context.WithTimeout(context.Background(), s.shutdownTimeout)
	defer cancel()

	// 优雅关闭服务器
	if err := Shutdown(shutdownCtx, s.server); err != nil {
		log.Printf("Failed to shutdown %s pprof server: %v", s.name, err)
		return err
	}

	return nil
}
