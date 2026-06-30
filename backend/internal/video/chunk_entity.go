// Package video 提供视频相关的业务逻辑、数据访问和 HTTP 处理层，
// 包括视频管理、点赞、评论、标签、分片上传和热度缓存等功能。
package video

// ChunkSize 单个分片的大小，默认为 5 MB
const ChunkSize = 5 << 20 // 5 MB

// ChunkUploadSession 表示分片上传会话，记录上传过程中的状态信息。
type ChunkUploadSession struct {
	// UploadID 上传会话唯一标识
	UploadID string `json:"upload_id"`
	// AccountID 上传用户的账号ID
	AccountID uint `json:"account_id"`
	// Filename 原始文件名
	Filename string `json:"filename"`
	// FileSize 文件总大小（字节）
	FileSize int64 `json:"file_size"`
	// ChunkSize 每个分片的大小（字节）
	ChunkSize int64 `json:"chunk_size"`
	// TotalChunks 分片总数
	TotalChunks int `json:"total_chunks"`
	// FileHash 文件整体的哈希值，用于完整性校验
	FileHash string `json:"file_hash"`
	// UploadedBits 分片上传状态位图，true 表示对应分片已上传
	UploadedBits []bool `json:"uploaded_bits"`
}

// UploadedChunks 返回所有已上传分片的索引列表。
//
// 返回值:
//   - []int: 已上传分片的索引数组
func (s *ChunkUploadSession) UploadedChunks() []int {
	var indices []int
	// 遍历所有分片状态，收集已上传的分片索引
	for i, uploaded := range s.UploadedBits {
		if uploaded {
			indices = append(indices, i)
		}
	}
	return indices
}

// IsComplete 检查所有分片是否都已上传完成。
//
// 返回值:
//   - bool: true 表示所有分片均已上传，false 表示仍有未上传的分片
func (s *ChunkUploadSession) IsComplete() bool {
	// 遍历所有分片状态，只要有一个未上传则返回 false
	for _, b := range s.UploadedBits {
		if !b {
			return false
		}
	}
	return true
}

// InitChunkUploadRequest 初始化分片上传的请求参数
type InitChunkUploadRequest struct {
	// Filename 文件名
	Filename string `json:"filename" binding:"required"`
	// FileSize 文件总大小
	FileSize int64 `json:"file_size" binding:"required,min=1"`
	// ChunkSize 分片大小
	ChunkSize int64 `json:"chunk_size" binding:"required,min=1"`
	// TotalChunks 分片总数
	TotalChunks int `json:"total_chunks" binding:"required,min=1"`
	// FileHash 文件哈希值
	FileHash string `json:"file_hash" binding:"required"`
}

// UploadChunkRequest 上传单个分片的请求参数
type UploadChunkRequest struct {
	// UploadID 上传会话ID
	UploadID string `form:"upload_id" binding:"required"`
	// ChunkIndex 分片索引，从 0 开始
	ChunkIndex int `form:"chunk_index" binding:"min=0"`
	// ChunkHash 分片数据的哈希值，用于校验
	ChunkHash string `form:"chunk_hash" binding:"required"`
}

// ChunkStatusRequest 查询分片上传状态的请求参数
type ChunkStatusRequest struct {
	// UploadID 上传会话ID
	UploadID string `json:"upload_id" binding:"required"`
}

// CompleteChunkUploadRequest 完成分片上传的请求参数
type CompleteChunkUploadRequest struct {
	// UploadID 上传会话ID
	UploadID string `json:"upload_id" binding:"required"`
}
