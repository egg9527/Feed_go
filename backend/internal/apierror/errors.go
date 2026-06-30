package apierror

import (
	"errors"
	"net/http"

	"gorm.io/gorm"
)

// apierror 模块：统一 API 错误处理
// 提供标准化的错误类型和 HTTP 状态码映射，简化各模块的错误响应

var (
	ErrUnauthorized = errors.New("unauthorized") // 未授权：用户未登录或 token 无效
	ErrValidation   = errors.New("validation error") // 参数校验失败：请求参数不符合规范
)

// ClassifyHTTPStatus 根据错误类型映射到对应的 HTTP 状态码
// 用于统一各 Handler 的错误响应格式
//
// 错误 -> HTTP 状态码映射：
//   - nil -> 200 OK
//   - ErrUnauthorized -> 401 Unauthorized
//   - ErrValidation -> 400 Bad Request
//   - gorm.ErrRecordNotFound -> 404 Not Found
//   - 其他错误 -> 500 Internal Server Error
func ClassifyHTTPStatus(err error) int {
	switch {
	case err == nil:
		return http.StatusOK
	case errors.Is(err, ErrUnauthorized):
		return http.StatusUnauthorized
	case errors.Is(err, ErrValidation):
		return http.StatusBadRequest
	case errors.Is(err, gorm.ErrRecordNotFound):
		return http.StatusNotFound
	default:
		return http.StatusInternalServerError
	}
}
