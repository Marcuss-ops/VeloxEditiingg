package pipeline

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"velox-shared/contract"
)

type planReceiptSigner struct {
	privateKey ed25519.PrivateKey
	keyID      string
}

func loadPlanReceiptSigner(path, keyID string) (*planReceiptSigner, error) {
	path, keyID = strings.TrimSpace(path), strings.TrimSpace(keyID)
	if path == "" || keyID == "" {
		return nil, errors.New("plan receipt signer path and key id are required")
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("stat plan receipt signing key: %w", err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		return nil, errors.New("plan receipt signing key must be a regular file accessible only to its owner")
	}
	encoded, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read plan receipt signing key: %w", err)
	}
	text := strings.TrimSpace(string(encoded))
	keyBytes, err := base64.StdEncoding.DecodeString(text)
	if err != nil {
		keyBytes, err = base64.RawStdEncoding.DecodeString(text)
	}
	if err != nil {
		return nil, fmt.Errorf("decode plan receipt signing key: %w", err)
	}
	if len(keyBytes) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("plan receipt signing key has %d bytes; want %d", len(keyBytes), ed25519.PrivateKeySize)
	}
	return &planReceiptSigner{privateKey: ed25519.PrivateKey(append([]byte(nil), keyBytes...)), keyID: keyID}, nil
}

func (s *planReceiptSigner) issue(plan *contract.CompiledRenderPlanV2, expiresAt time.Time) (*contract.CertifiedPlanReceiptV1, error) {
	if s == nil || len(s.privateKey) != ed25519.PrivateKeySize {
		return nil, errors.New("plan receipt signer is not configured")
	}
	receipt, err := contract.NewCertifiedPlanReceiptV1(plan, "1.0.0", s.keyID, expiresAt, s.privateKey)
	if err != nil {
		return nil, err
	}
	return &receipt, nil
}

func (s *planReceiptSigner) verify(receipt *contract.CertifiedPlanReceiptV1, plan *contract.CompiledRenderPlanV2, now time.Time) error {
	if s == nil || len(s.privateKey) != ed25519.PrivateKeySize {
		return errors.New("plan receipt signer is not configured")
	}
	if receipt == nil || receipt.KeyID != s.keyID {
		return errors.New("certified plan receipt is missing or uses an unknown key id")
	}
	return receipt.Verify(plan, s.privateKey.Public().(ed25519.PublicKey), now)
}

func planContainsVideoSource(plan *contract.CompiledRenderPlanV2) bool {
	return plan != nil && len(plan.VideoTracks) > 0
}

func (h *Handlers) issuePlanReceipt(plan *contract.CompiledRenderPlanV2, expiresAt time.Time) (*contract.CertifiedPlanReceiptV1, error) {
	if h == nil || h.planReceiptSigner == nil {
		if h != nil && h.planReceiptSignerErr != nil {
			return nil, fmt.Errorf("Master plan receipt signing is unavailable: %w", h.planReceiptSignerErr)
		}
		return nil, errors.New("Master plan receipt signing is unavailable")
	}
	return h.planReceiptSigner.issue(plan, expiresAt)
}

func (h *Handlers) verifyPlanReceipt(receipt *contract.CertifiedPlanReceiptV1, plan *contract.CompiledRenderPlanV2, now time.Time) error {
	if h == nil || h.planReceiptSigner == nil {
		if h != nil && h.planReceiptSignerErr != nil {
			return fmt.Errorf("Master plan receipt verification is unavailable: %w", h.planReceiptSignerErr)
		}
		return errors.New("Master plan receipt verification is unavailable")
	}
	return h.planReceiptSigner.verify(receipt, plan, now)
}

func issuePlanReceiptIntoPayload(signer *planReceiptSigner, payload map[string]interface{}, planJSON string) error {
	if strings.TrimSpace(planJSON) == "" {
		return errors.New("compiled plan is missing while issuing receipt")
	}
	var shape struct {
		VideoTracks []json.RawMessage `json:"video_tracks"`
	}
	if err := json.Unmarshal([]byte(planJSON), &shape); err != nil {
		return fmt.Errorf("inspect finalized plan for receipt: %w", err)
	}
	if len(shape.VideoTracks) == 0 {
		return nil
	}
	plan, err := contract.DecodeCompiledRenderPlanV2([]byte(planJSON))
	if err != nil {
		return fmt.Errorf("decode finalized plan for receipt: %w", err)
	}
	if !planContainsVideoSource(plan) {
		return nil
	}
	if signer == nil {
		return errors.New("Master plan receipt signing is unavailable")
	}
	receipt, err := signer.issue(plan, time.Now().UTC().Add(5*time.Minute))
	if err != nil {
		return err
	}
	payload[contract.PayloadKeyCertifiedPlanReceipt] = receipt
	return nil
}
