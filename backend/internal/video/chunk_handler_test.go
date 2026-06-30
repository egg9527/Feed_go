// Package video 提供视频相关的业务逻辑、数据访问和 HTTP 处理层，
// 包括视频管理、点赞、评论、标签、分片上传和热度缓存等功能。
package video

import (
	"bytes"
	"crypto/md5"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	rediscache "feedsystem_video_go/internal/middleware/redis"

	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	goredis "github.com/redis/go-redis/v9"
)

// ── 测试辅助函数 ──

// testAccountID 测试用的账号ID
const testAccountID uint = 1

// setupTestEnv 设置测试环境，包括 miniredis、临时目录和分片上传处理器。
//
// 参数:
//   - t: 测试对象
//
// 返回值:
//   - *ChunkUploadHandler: 分片上传处理器
//   - func: 清理函数，测试结束后调用
func setupTestEnv(t *testing.T) (*ChunkUploadHandler, func()) {
	t.Helper()
	gin.SetMode(gin.TestMode)

	// 启动 miniredis 模拟 Redis
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("start miniredis: %v", err)
	}

	// 创建 Redis 客户端
	client := rediscache.NewClient(
		goredis.NewClient(&goredis.Options{Addr: mr.Addr()}),
		"",
	)
	handler := NewChunkUploadHandler(client)

	// 保存当前工作目录并创建临时目录
	origDir, _ := os.Getwd()
	tmpDir, err := os.MkdirTemp("", "chunk-upload-test-*")
	if err != nil {
		t.Fatalf("create temp dir: %v", err)
	}
	// 切换到临时目录
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatalf("chdir: %v", err)
	}

	// 清理函数：恢复工作目录、删除临时文件、关闭 Redis
	cleanup := func() {
		os.Chdir(origDir)
		os.RemoveAll(tmpDir)
		client.Close()
		mr.Close()
	}
	return handler, cleanup
}

// newJSONContext 创建一个 JSON 请求的 Gin 测试上下文。
//
// 参数:
//   - t: 测试对象
//   - path: 请求路径
//   - body: 请求体对象（会被序列化为 JSON）
//
// 返回值:
//   - *gin.Context: Gin 上下文
//   - *httptest.ResponseRecorder: 响应记录器
func newJSONContext(t *testing.T, path string, body interface{}) (*gin.Context, *httptest.ResponseRecorder) {
	t.Helper()
	// 序列化请求体
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	// 创建 HTTP 请求
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	req.Host = "localhost"

	// 创建响应记录器和 Gin 上下文
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = req
	// 设置测试账号ID
	c.Set("accountID", testAccountID)
	return c, rec
}

// newMultipartContext 创建一个 multipart/form-data 请求的 Gin 测试上下文，
// 用于测试文件上传。
//
// 参数:
//   - t: 测试对象
//   - path: 请求路径
//   - fields: 表单字段键值对
//   - fileContent: 上传文件的内容
//
// 返回值:
//   - *gin.Context: Gin 上下文
//   - *httptest.ResponseRecorder: 响应记录器
func newMultipartContext(t *testing.T, path string, fields map[string]string, fileContent []byte) (*gin.Context, *httptest.ResponseRecorder) {
	t.Helper()
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)

	// 写入表单字段
	for k, v := range fields {
		if err := writer.WriteField(k, v); err != nil {
			t.Fatalf("write field %s: %v", k, err)
		}
	}
	// 创建文件表单字段并写入文件内容
	part, err := writer.CreateFormFile("file", "chunk.bin")
	if err != nil {
		t.Fatalf("create form file: %v", err)
	}
	if _, err := part.Write(fileContent); err != nil {
		t.Fatalf("write file: %v", err)
	}
	writer.Close()

	// 创建 HTTP 请求
	req := httptest.NewRequest(http.MethodPost, path, &buf)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	req.Host = "localhost"

	// 创建响应记录器和 Gin 上下文
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = req
	c.Set("accountID", testAccountID)
	return c, rec
}

// computeMD5 计算字节数组的 MD5 哈希值，返回十六进制字符串。
//
// 参数:
//   - data: 待计算的数据
//
// 返回值:
//   - string: MD5 十六进制字符串
func computeMD5(data []byte) string {
	h := md5.Sum(data)
	return hex.EncodeToString(h[:])
}

// parseJSON 解析响应体中的 JSON 数据。
//
// 参数:
//   - t: 测试对象
//   - rec: 响应记录器
//
// 返回值:
//   - map[string]interface{}: 解析后的 JSON 映射
func parseJSON(t *testing.T, rec *httptest.ResponseRecorder) map[string]interface{} {
	t.Helper()
	var m map[string]interface{}
	if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil {
		t.Fatalf("parse json: %v, body: %s", err, rec.Body.String())
	}
	return m
}

// makeTestChunks 生成测试用的分片数据，包括分片内容、分片哈希和整体文件哈希。
//
// 参数:
//   - t: 测试对象
//   - totalChunks: 分片总数
//   - chunkSize: 每个分片的大小（字节）
//
// 返回值:
//   - [][]byte: 分片数据数组
//   - []string: 每个分片的 MD5 哈希数组
//   - string: 整个文件的 MD5 哈希
func makeTestChunks(t *testing.T, totalChunks, chunkSize int) ([][]byte, []string, string) {
	t.Helper()
	chunks := make([][]byte, totalChunks)
	chunkHashes := make([]string, totalChunks)
	var full bytes.Buffer
	// 生成随机分片数据
	for i := 0; i < totalChunks; i++ {
		data := make([]byte, chunkSize)
		if _, err := rand.Read(data); err != nil {
			t.Fatalf("rand read: %v", err)
		}
		chunks[i] = data
		// 计算分片哈希
		chunkHashes[i] = computeMD5(data)
		full.Write(data)
	}
	return chunks, chunkHashes, computeMD5(full.Bytes())
}

// initUpload 初始化分片上传会话。
//
// 参数:
//   - t: 测试对象
//   - h: 分片上传处理器
//   - filename: 文件名
//   - fileSize: 文件总大小
//   - chunkSize: 分片大小
//   - totalChunks: 分片总数
//   - fileHash: 文件整体哈希
//
// 返回值:
//   - string: 上传会话ID
func initUpload(t *testing.T, h *ChunkUploadHandler, filename string, fileSize int64, chunkSize int64, totalChunks int, fileHash string) string {
	t.Helper()
	c, rec := newJSONContext(t, "/video/chunk/init", InitChunkUploadRequest{
		Filename:    filename,
		FileSize:    fileSize,
		ChunkSize:   chunkSize,
		TotalChunks: totalChunks,
		FileHash:    fileHash,
	})
	h.InitChunkUpload(c)
	if rec.Code != http.StatusOK {
		t.Fatalf("init: expected 200, got %d, body: %s", rec.Code, rec.Body.String())
	}
	resp := parseJSON(t, rec)
	return resp["upload_id"].(string)
}

// uploadChunk 上传单个分片。
//
// 参数:
//   - t: 测试对象
//   - h: 分片上传处理器
//   - uploadID: 上传会话ID
//   - chunkIndex: 分片索引
//   - chunkHash: 分片哈希值
//   - chunkData: 分片数据
func uploadChunk(t *testing.T, h *ChunkUploadHandler, uploadID string, chunkIndex int, chunkHash string, chunkData []byte) {
	t.Helper()
	c, rec := newMultipartContext(t, "/video/chunk/upload", map[string]string{
		"upload_id":   uploadID,
		"chunk_index": fmt.Sprintf("%d", chunkIndex),
		"chunk_hash":  chunkHash,
	}, chunkData)
	h.UploadChunk(c)
	if rec.Code != http.StatusOK {
		t.Fatalf("upload chunk %d: expected 200, got %d, body: %s", chunkIndex, rec.Code, rec.Body.String())
	}
}

// completeUpload 完成分片上传。
//
// 参数:
//   - t: 测试对象
//   - h: 分片上传处理器
//   - uploadID: 上传会话ID
//
// 返回值:
//   - map[string]interface{}: 响应数据
func completeUpload(t *testing.T, h *ChunkUploadHandler, uploadID string) map[string]interface{} {
	t.Helper()
	c, rec := newJSONContext(t, "/video/chunk/complete", CompleteChunkUploadRequest{UploadID: uploadID})
	h.CompleteChunkUpload(c)
	return parseJSON(t, rec)
}

// readMergedFile 从响应 URL 中提取文件路径并读取合并后的文件内容。
// URL 格式: http://localhost/static/videos/<accountID>/<date>/<name>.mp4
//
// 参数:
//   - t: 测试对象
//   - resp: 完成上传的响应数据
//
// 返回值:
//   - []byte: 合并后的文件内容
func readMergedFile(t *testing.T, resp map[string]interface{}) []byte {
	t.Helper()
	urlStr := resp["url"].(string)
	idx := len("http://localhost/static/")
	// 将 URL 路径转换为本地文件系统路径
	fsPath := filepath.Join(".run", "uploads", urlStr[idx:])
	data, err := os.ReadFile(fsPath)
	if err != nil {
		t.Fatalf("read merged file %s: %v", fsPath, err)
	}
	return data
}

// ── 测试用例 ──

// TestFullChunkUploadFlow 测试完整的分片上传流程，
// 包括初始化上传、上传所有分片、完成合并，并验证合并后的文件内容与原数据一致。
func TestFullChunkUploadFlow(t *testing.T) {
	h, cleanup := setupTestEnv(t)
	defer cleanup()

	chunkSize := 1024
	totalChunks := 3
	// 生成测试分片数据
	chunks, chunkHashes, fileHash := makeTestChunks(t, totalChunks, chunkSize)

	// 初始化上传
	uploadID := initUpload(t, h, "test.mp4", int64(totalChunks*chunkSize), int64(chunkSize), totalChunks, fileHash)

	// 上传所有分片
	for i := 0; i < totalChunks; i++ {
		uploadChunk(t, h, uploadID, i, chunkHashes[i], chunks[i])
	}

	// 完成上传
	c, rec := newJSONContext(t, "/video/chunk/complete", CompleteChunkUploadRequest{UploadID: uploadID})
	h.CompleteChunkUpload(c)
	if rec.Code != http.StatusOK {
		t.Fatalf("complete: expected 200, got %d, body: %s", rec.Code, rec.Body.String())
	}
	resp := parseJSON(t, rec)
	// 验证响应中包含 URL
	if resp["url"] == nil || resp["play_url"] == nil {
		t.Fatal("complete response missing url or play_url")
	}

	// 验证合并后的文件内容与原始分片合并结果一致
	merged := readMergedFile(t, resp)
	var expected bytes.Buffer
	for _, ch := range chunks {
		expected.Write(ch)
	}
	if !bytes.Equal(merged, expected.Bytes()) {
		t.Fatalf("merged file content mismatch: got %d bytes, want %d bytes", len(merged), expected.Len())
	}

	// 验证临时目录已被清理
	tmpDir := filepath.Join(".run", "uploads", "tmp", uploadID)
	if _, err := os.Stat(tmpDir); !os.IsNotExist(err) {
		t.Fatalf("temp dir should be removed: %s", tmpDir)
	}
}

// TestBreakpointResume 测试断点续传功能，
// 验证使用相同文件哈希重新初始化上传时能恢复已有会话和已上传分片。
func TestBreakpointResume(t *testing.T) {
	h, cleanup := setupTestEnv(t)
	defer cleanup()

	chunkSize := 512
	totalChunks := 4
	// 生成测试分片数据
	chunks, chunkHashes, fileHash := makeTestChunks(t, totalChunks, chunkSize)

	// 初始化上传
	uploadID := initUpload(t, h, "resume.mp4", int64(totalChunks*chunkSize), int64(chunkSize), totalChunks, fileHash)

	// 先上传前 2 个分片
	for i := 0; i < 2; i++ {
		uploadChunk(t, h, uploadID, i, chunkHashes[i], chunks[i])
	}

	// 使用相同的 file_hash 重新初始化，应该恢复已有会话（断点续传）
	c, rec := newJSONContext(t, "/video/chunk/init", InitChunkUploadRequest{
		Filename:    "resume.mp4",
		FileSize:    int64(totalChunks * chunkSize),
		ChunkSize:   int64(chunkSize),
		TotalChunks: totalChunks,
		FileHash:    fileHash,
	})
	h.InitChunkUpload(c)
	if rec.Code != http.StatusOK {
		t.Fatalf("re-init: expected 200, got %d, body: %s", rec.Code, rec.Body.String())
	}
	resp := parseJSON(t, rec)

	// 验证上传ID未变化
	resumedID := resp["upload_id"].(string)
	if resumedID != uploadID {
		t.Fatalf("resume should return same upload_id: got %s, want %s", resumedID, uploadID)
	}

	// 验证已上传的分片数量为 2
	chunkList := resp["uploaded_chunks"].([]interface{})
	if len(chunkList) != 2 {
		t.Fatalf("expected 2 uploaded chunks on resume, got %d", len(chunkList))
	}

	// 上传剩余的分片并完成上传
	for i := 2; i < totalChunks; i++ {
		uploadChunk(t, h, uploadID, i, chunkHashes[i], chunks[i])
	}

	// 完成上传并验证文件内容
	resp = completeUpload(t, h, uploadID)
	merged := readMergedFile(t, resp)
	var expected bytes.Buffer
	for _, ch := range chunks {
		expected.Write(ch)
	}
	if !bytes.Equal(merged, expected.Bytes()) {
		t.Fatalf("merged file mismatch after resume")
	}
}

// TestIdempotentChunkUpload 测试分片上传的幂等性，
// 验证同一个分片上传多次都能成功且不会出错。
func TestIdempotentChunkUpload(t *testing.T) {
	h, cleanup := setupTestEnv(t)
	defer cleanup()

	chunkSize := 256
	totalChunks := 2
	// 生成测试分片数据
	chunks, chunkHashes, fileHash := makeTestChunks(t, totalChunks, chunkSize)

	// 初始化上传
	uploadID := initUpload(t, h, "idempotent.mp4", int64(totalChunks*chunkSize), int64(chunkSize), totalChunks, fileHash)

	// 上传分片 0 两次，两次都应该成功（幂等性）
	uploadChunk(t, h, uploadID, 0, chunkHashes[0], chunks[0])
	uploadChunk(t, h, uploadID, 0, chunkHashes[0], chunks[0])

	// 上传分片 1
	uploadChunk(t, h, uploadID, 1, chunkHashes[1], chunks[1])

	// 完成上传，验证成功
	c, rec := newJSONContext(t, "/video/chunk/complete", CompleteChunkUploadRequest{UploadID: uploadID})
	h.CompleteChunkUpload(c)
	if rec.Code != http.StatusOK {
		t.Fatalf("complete: expected 200, got %d, body: %s", rec.Code, rec.Body.String())
	}
}

// TestHashMismatch 测试分片哈希校验失败的情况，
// 验证哈希不匹配时返回错误，且使用正确哈希重试能成功。
func TestHashMismatch(t *testing.T) {
	h, cleanup := setupTestEnv(t)
	defer cleanup()

	chunkSize := 256
	totalChunks := 1
	// 生成测试分片数据
	chunks, _, fileHash := makeTestChunks(t, totalChunks, chunkSize)

	// 初始化上传
	uploadID := initUpload(t, h, "hashfail.mp4", int64(chunkSize), int64(chunkSize), totalChunks, fileHash)

	// 使用错误的哈希上传，应该返回 400 错误
	c, rec := newMultipartContext(t, "/video/chunk/upload", map[string]string{
		"upload_id":   uploadID,
		"chunk_index": "0",
		"chunk_hash":  "deadbeef000000000000000000000000",
	}, chunks[0])
	h.UploadChunk(c)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for hash mismatch, got %d", rec.Code)
	}
	resp := parseJSON(t, rec)
	// 验证错误信息
	if resp["error"] != "chunk hash mismatch" {
		t.Fatalf("unexpected error: %v", resp["error"])
	}
	// 验证响应中包含期望和实际的哈希值
	if resp["expected"] == nil || resp["actual"] == nil {
		t.Fatal("response should contain expected and actual hash")
	}
	// 验证实际哈希值正确
	actualHash := computeMD5(chunks[0])
	if resp["actual"] != actualHash {
		t.Fatalf("actual hash: got %v, want %s", resp["actual"], actualHash)
	}

	// 使用正确的哈希重试，应该成功
	uploadChunk(t, h, uploadID, 0, actualHash, chunks[0])
}

// TestIncompleteMerge 测试分片未全部上传时尝试完成上传的情况，
// 验证返回错误并提示缺失分片数量，补齐后能成功完成。
func TestIncompleteMerge(t *testing.T) {
	h, cleanup := setupTestEnv(t)
	defer cleanup()

	chunkSize := 128
	totalChunks := 5
	// 生成测试分片数据
	chunks, chunkHashes, fileHash := makeTestChunks(t, totalChunks, chunkSize)

	// 初始化上传
	uploadID := initUpload(t, h, "incomplete.mp4", int64(totalChunks*chunkSize), int64(chunkSize), totalChunks, fileHash)

	// 只上传 3 个分片（共 5 个）
	for i := 0; i < 3; i++ {
		uploadChunk(t, h, uploadID, i, chunkHashes[i], chunks[i])
	}

	// 尝试完成上传，应该返回 400 错误
	c, rec := newJSONContext(t, "/video/chunk/complete", CompleteChunkUploadRequest{UploadID: uploadID})
	h.CompleteChunkUpload(c)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for incomplete, got %d", rec.Code)
	}
	resp := parseJSON(t, rec)
	// 验证错误信息和统计数据
	if resp["error"] != "not all chunks uploaded" {
		t.Fatalf("unexpected error: %v", resp["error"])
	}
	if int(resp["missing"].(float64)) != 2 {
		t.Fatalf("expected missing=2, got %v", resp["missing"])
	}
	if int(resp["completed"].(float64)) != 3 {
		t.Fatalf("expected completed=3, got %v", resp["completed"])
	}
	if int(resp["total"].(float64)) != 5 {
		t.Fatalf("expected total=5, got %v", resp["total"])
	}

	// 上传剩余的分片并重试完成
	for i := 3; i < totalChunks; i++ {
		uploadChunk(t, h, uploadID, i, chunkHashes[i], chunks[i])
	}
	c, rec = newJSONContext(t, "/video/chunk/complete", CompleteChunkUploadRequest{UploadID: uploadID})
	h.CompleteChunkUpload(c)
	if rec.Code != http.StatusOK {
		t.Fatalf("complete after fix: expected 200, got %d, body: %s", rec.Code, rec.Body.String())
	}
}

// TestChunkStatus 测试分片上传状态查询功能，
// 验证随着分片上传，已上传分片数量正确增加。
func TestChunkStatus(t *testing.T) {
	h, cleanup := setupTestEnv(t)
	defer cleanup()

	chunkSize := 256
	totalChunks := 3
	// 生成测试分片数据
	chunks, chunkHashes, fileHash := makeTestChunks(t, totalChunks, chunkSize)

	// 初始化上传
	uploadID := initUpload(t, h, "status.mp4", int64(totalChunks*chunkSize), int64(chunkSize), totalChunks, fileHash)

	// 断言函数：验证已上传分片数量
	assertStatus := func(wantCount int) {
		t.Helper()
		c, rec := newJSONContext(t, "/video/chunk/status", ChunkStatusRequest{UploadID: uploadID})
		h.ChunkStatus(c)
		if rec.Code != http.StatusOK {
			t.Fatalf("status: expected 200, got %d", rec.Code)
		}
		resp := parseJSON(t, rec)
		list, _ := resp["uploaded_chunks"].([]interface{})
		if len(list) != wantCount {
			t.Fatalf("expected %d uploaded chunks, got %d", wantCount, len(list))
		}
		if int(resp["total_chunks"].(float64)) != totalChunks {
			t.Fatalf("expected total_chunks=%d", totalChunks)
		}
	}

	// 初始状态：0 个分片已上传
	assertStatus(0)

	// 上传第 1 个分片后：1 个已上传
	uploadChunk(t, h, uploadID, 0, chunkHashes[0], chunks[0])
	assertStatus(1)

	// 上传剩余 2 个分片后：3 个已上传
	uploadChunk(t, h, uploadID, 1, chunkHashes[1], chunks[1])
	uploadChunk(t, h, uploadID, 2, chunkHashes[2], chunks[2])
	assertStatus(3)
}
