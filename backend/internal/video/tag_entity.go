// Package video 提供视频相关的业务逻辑、数据访问和 HTTP 处理层，
// 包括视频管理、点赞、评论、标签、分片上传和热度缓存等功能。
package video

import "regexp"

// Tag 表示视频标签实体，存储标签的唯一标识和名称。
type Tag struct {
	// ID 标签唯一标识，主键
	ID uint `gorm:"primaryKey" json:"id"`
	// Name 标签名称，唯一索引
	Name string `gorm:"uniqueIndex;type:varchar(100);not null" json:"name"`
}

// VideoTag 表示视频与标签的关联关系，用于多对多映射。
type VideoTag struct {
	// ID 关联记录唯一标识，主键
	ID uint `gorm:"primaryKey"`
	// VideoID 视频ID
	VideoID uint `gorm:"index;not null"`
	// TagID 标签ID
	TagID uint `gorm:"index;not null"`
}

// tagRegex 用于从文本中提取标签的正则表达式，
// 匹配以 # 开头的字母、数字和下划线组合。
var tagRegex = regexp.MustCompile(`#([\p{L}\p{N}_]+)`)

// ExtractTags 从文本中提取所有以 # 开头的标签，
// 并自动去重，保持首次出现的顺序。
//
// 参数:
//   - text: 待提取标签的原始文本
//
// 返回值:
//   - []string: 提取出的标签列表，不包含 # 符号前缀
func ExtractTags(text string) []string {
	// 查找所有匹配的标签
	matches := tagRegex.FindAllStringSubmatch(text, -1)
	// 使用 map 记录已出现的标签，实现去重
	seen := make(map[string]bool)
	var tags []string
	for _, m := range matches {
		// 提取标签内容（第 1 个分组）
		tag := m[1]
		// 仅添加未出现过的标签
		if !seen[tag] {
			seen[tag] = true
			tags = append(tags, tag)
		}
	}
	return tags
}
