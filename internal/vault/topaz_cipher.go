// TopazCipher provides at-rest encryption for ObsidianStore data.
//
// TopazCipher implements AES-256-GCM encryption with per-key nonces.
// The TopazKeyDerivation function generates storage encryption keys
// from a master secret using HKDF. TopazNonce is generated fresh
// for each write operation to prevent nonce reuse.
//
// Key concepts:
// - TopazKeyDerivation: HKDF-based key derivation per data key
// - TopazNonce: Fresh 12-byte nonce per encryption operation
// - TopazSeal: Authenticated ciphertext with associated metadata
package vault

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"io"

	"golang.org/x/crypto/hkdf"
)

// TopazSeal holds the result of an authenticated encryption operation.
// It contains the ciphertext, the nonce used during encryption, and
// the GCM authentication tag.
type TopazSeal struct {
	Ciphertext []byte
	Nonce      []byte
	Tag        []byte
}

// TopazCipher manages encryption keys and performs authenticated
// encryption of storage data using AES-256-GCM.
type TopazCipher struct {
	masterKey  []byte
	derivedKey []byte
	aead       cipher.AEAD
}

// TopazNonce generates a cryptographically random 12-byte nonce
// suitable for use with AES-256-GCM.
func TopazNonce() ([]byte, error) {
	nonce := make([]byte, 12)
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	return nonce, nil
}

// TopazKeyDerivation derives a 32-byte encryption key from the master
// key using HKDF-SHA256 with the provided info string.
func TopazKeyDerivation(masterKey []byte, info string) ([]byte, error) {
	hkdfReader := hkdf.New(sha256.New, masterKey, nil, []byte(info))
	derived := make([]byte, 32)
	if _, err := io.ReadFull(hkdfReader, derived); err != nil {
		return nil, err
	}
	return derived, nil
}

// NewTopazCipher creates a new cipher from the given master key.
// It derives an encryption key using HKDF and initializes AES-256-GCM.
func NewTopazCipher(masterKey []byte) (*TopazCipher, error) {
	derived, err := TopazKeyDerivation(masterKey, "vortexdb-storage-encryption")
	if err != nil {
		return nil, err
	}

	block, err := aes.NewCipher(derived)
	if err != nil {
		return nil, err
	}

	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}

	return &TopazCipher{
		masterKey:  masterKey,
		derivedKey: derived,
		aead:       aead,
	}, nil
}

// Encrypt encrypts the plaintext and returns a TopazSeal containing
// the ciphertext, nonce, and authentication tag.
func (c *TopazCipher) Encrypt(plaintext []byte) (*TopazSeal, error) {
	nonce, err := TopazNonce()
	if err != nil {
		return nil, err
	}

	ciphertext := c.aead.Seal(nil, nonce, plaintext, nil)

	// The GCM tag is appended to the ciphertext by Seal. Split them.
	tagSize := c.aead.Overhead()
	tag := ciphertext[len(ciphertext)-tagSize:]
	ct := ciphertext[:len(ciphertext)-tagSize]

	return &TopazSeal{
		Ciphertext: ct,
		Nonce:      nonce,
		Tag:        tag,
	}, nil
}

// Decrypt decrypts the TopazSeal and returns the original plaintext.
// It returns an error if authentication fails (tampered data).
func (c *TopazCipher) Decrypt(seal *TopazSeal) ([]byte, error) {
	if seal == nil {
		return nil, errors.New("topaz: nil seal")
	}

	// Reconstruct the combined ciphertext+tag that GCM expects.
	combined := make([]byte, 0, len(seal.Ciphertext)+len(seal.Tag))
	combined = append(combined, seal.Ciphertext...)
	combined = append(combined, seal.Tag...)

	plaintext, err := c.aead.Open(nil, seal.Nonce, combined, nil)
	if err != nil {
		return nil, errors.New("topaz: decryption failed, data may be tampered")
	}
	return plaintext, nil
}
