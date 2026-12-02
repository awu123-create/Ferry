package api

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
)

// decodeJSONBody 在 http.MaxBytesReader 限流下读取整个请求体并严格解码为 JSON 对象：
// 空体、全空白体与顶层非 `{` 字面量（含 null）一律返回错误，交由调用方统一返回 400 INVALID_JSON。
func decodeJSONBody(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any) error {
	raw, err := readBody(w, r, maxBytes)
	if err != nil {
		return err
	}
	return decodeStrictJSONObject(raw, dst)
}

// decodeOptionalJSONBody 与 decodeJSONBody 共用严格对象解码，但把空/全空白体视同 `{}`。
func decodeOptionalJSONBody(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any) error {
	raw, err := readBody(w, r, maxBytes)
	if err != nil {
		return err
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	return decodeStrictJSONObject(raw, dst)
}

func readBody(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, error) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, errors.New("request body must not exceed the allowed byte size")
	}
	return raw, nil
}

// decodeStrictJSONObject 校验非空字节为顶层 JSON 对象后解码到 dst：
// json/v2 对结构体遇到顶层字面量 null 是空操作且不报错，必须在这里直接拒绝。
func decodeStrictJSONObject(raw []byte, dst any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("request body must be a JSON object")
	}
	return json.Unmarshal(raw, dst, json.RejectUnknownMembers(true))
}
