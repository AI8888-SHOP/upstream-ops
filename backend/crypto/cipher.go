// Package crypto 提供配置密钥的对称加解密（AES）。
package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
)

// Cipher 对敏感字段做对称加密。主密钥通过 APP_SECRET 环境变量配置，长度任意，
// 内部统一 sha256 衍生 32 字节 AES key。
type Cipher struct {
	aead     cipher.AEAD
	material []byte
}

func NewCipher(key string) (*Cipher, error) {
	if key == "" {
		return nil, errors.New("APP_SECRET is empty")
	}
	sum := sha256.Sum256([]byte(key))
	block, err := aes.NewCipher(sum[:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &Cipher{aead: aead, material: sum[:]}, nil
}

func (c *Cipher) Encrypt(plain string) (string, error) {
	if plain == "" {
		return "", nil
	}
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	out := c.aead.Seal(nonce, nonce, []byte(plain), nil)
	return base64.StdEncoding.EncodeToString(out), nil
}

func (c *Cipher) Decrypt(cipherText string) (string, error) {
	if cipherText == "" {
		return "", nil
	}
	raw, err := base64.StdEncoding.DecodeString(cipherText)
	if err != nil {
		return "", err
	}
	ns := c.aead.NonceSize()
	if len(raw) < ns {
		return "", errors.New("ciphertext too short")
	}
	nonce, data := raw[:ns], raw[ns:]
	plain, err := c.aead.Open(nil, nonce, data, nil)
	if err != nil {
		return "", err
	}
	return string(plain), nil
}

// SecretFingerprint 返回主密钥的不可逆指纹，用于派生与该密钥绑定的
// 校验值（例如一次性恢复码哈希），不会暴露主密钥本身。
func (c *Cipher) SecretFingerprint() string {
	if c == nil {
		return ""
	}
	sum := sha256.Sum256(c.material)
	return base64.RawURLEncoding.EncodeToString(sum[:])
}
