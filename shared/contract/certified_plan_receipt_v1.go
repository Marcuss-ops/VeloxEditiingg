package contract

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

const CertifiedPlanReceiptVersionV1 = 1

type CertifiedPlanReceiptAssetV1 struct {
	AssetID           string `json:"asset_id"`
	AssetSHA256       string `json:"asset_sha256"`
	CertificateSHA256 string `json:"certificate_sha256"`
}

// CertifiedPlanReceiptV1 binds the canonical plan bytes to the immutable
// source certificates accepted by the Master. The signature uses Ed25519 so
// Workers receive only the verification key.
type CertifiedPlanReceiptV1 struct {
	Version          int                           `json:"receipt_version"`
	ReceiptID        string                        `json:"receipt_id"`
	PlanSHA256       string                        `json:"plan_sha256"`
	ValidatorVersion string                        `json:"validator_version"`
	Assets           []CertifiedPlanReceiptAssetV1 `json:"assets"`
	Validation       string                        `json:"validation"`
	ExpiresAt        string                        `json:"expires_at"`
	KeyID            string                        `json:"key_id"`
	Signature        string                        `json:"signature"`
}

type certifiedPlanReceiptPayloadV1 struct {
	Version          int                           `json:"receipt_version"`
	ReceiptID        string                        `json:"receipt_id"`
	PlanSHA256       string                        `json:"plan_sha256"`
	ValidatorVersion string                        `json:"validator_version"`
	Assets           []CertifiedPlanReceiptAssetV1 `json:"assets"`
	Validation       string                        `json:"validation"`
	ExpiresAt        string                        `json:"expires_at"`
	KeyID            string                        `json:"key_id"`
}

func NewCertifiedPlanReceiptV1(plan *CompiledRenderPlanV2, validatorVersion, keyID string, expiresAt time.Time, privateKey ed25519.PrivateKey) (CertifiedPlanReceiptV1, error) {
	if len(privateKey) != ed25519.PrivateKeySize || strings.TrimSpace(validatorVersion) == "" || strings.TrimSpace(keyID) == "" {
		return CertifiedPlanReceiptV1{}, errors.New("certified plan receipt: signing key, validator version and key id are required")
	}
	if plan == nil {
		return CertifiedPlanReceiptV1{}, errors.New("certified plan receipt: plan is required")
	}
	if err := ValidateCompiledRenderPlanV2(plan); err != nil {
		return CertifiedPlanReceiptV1{}, fmt.Errorf("certified plan receipt: invalid plan: %w", err)
	}
	canonical, err := plan.CanonicalJSON()
	if err != nil {
		return CertifiedPlanReceiptV1{}, err
	}
	planHash := sha256.Sum256(canonical)
	assets, err := certifiedPlanReceiptAssets(plan)
	if err != nil {
		return CertifiedPlanReceiptV1{}, err
	}
	receiptNonce := make([]byte, 16)
	if _, err := rand.Read(receiptNonce); err != nil {
		return CertifiedPlanReceiptV1{}, fmt.Errorf("certified plan receipt: generate receipt id: %w", err)
	}
	receipt := CertifiedPlanReceiptV1{
		Version: CertifiedPlanReceiptVersionV1, ReceiptID: hex.EncodeToString(receiptNonce),
		PlanSHA256: hex.EncodeToString(planHash[:]), ValidatorVersion: strings.TrimSpace(validatorVersion),
		Assets: assets, Validation: "PASSED", ExpiresAt: expiresAt.UTC().Format(time.RFC3339Nano), KeyID: strings.TrimSpace(keyID),
	}
	payload, err := receipt.signingPayload()
	if err != nil {
		return CertifiedPlanReceiptV1{}, err
	}
	signature := ed25519.Sign(privateKey, payload)
	receipt.Signature = base64.RawURLEncoding.EncodeToString(signature)
	return receipt, nil
}

func (r CertifiedPlanReceiptV1) Verify(plan *CompiledRenderPlanV2, publicKey ed25519.PublicKey, now time.Time) error {
	if len(publicKey) != ed25519.PublicKeySize {
		return errors.New("certified plan receipt: verification key is invalid")
	}
	if r.Version != CertifiedPlanReceiptVersionV1 || r.Validation != "PASSED" || r.ReceiptID == "" || r.ValidatorVersion == "" || r.KeyID == "" {
		return errors.New("certified plan receipt: unsupported or incomplete receipt")
	}
	expiresAt, err := time.Parse(time.RFC3339Nano, r.ExpiresAt)
	if err != nil || !now.Before(expiresAt) {
		return errors.New("certified plan receipt: expired or invalid expiry")
	}
	payload, err := r.signingPayload()
	if err != nil {
		return err
	}
	signature, err := base64.RawURLEncoding.DecodeString(r.Signature)
	if err != nil || !ed25519.Verify(publicKey, payload, signature) {
		return errors.New("certified plan receipt: signature verification failed")
	}
	if plan == nil {
		return errors.New("certified plan receipt: plan is required")
	}
	if err := ValidateCompiledRenderPlanV2(plan); err != nil {
		return fmt.Errorf("certified plan receipt: plan is invalid: %w", err)
	}
	canonical, err := plan.CanonicalJSON()
	if err != nil {
		return err
	}
	planHash := sha256.Sum256(canonical)
	if hex.EncodeToString(planHash[:]) != r.PlanSHA256 {
		return errors.New("certified plan receipt: plan hash mismatch")
	}
	expectedAssets, err := certifiedPlanReceiptAssets(plan)
	if err != nil {
		return err
	}
	if len(expectedAssets) != len(r.Assets) {
		return errors.New("certified plan receipt: source certificate set mismatch")
	}
	providedAssets := append([]CertifiedPlanReceiptAssetV1(nil), r.Assets...)
	sort.Slice(providedAssets, func(i, j int) bool { return providedAssets[i].AssetID < providedAssets[j].AssetID })
	for i := range expectedAssets {
		if expectedAssets[i] != providedAssets[i] {
			return errors.New("certified plan receipt: source certificate identity mismatch")
		}
	}
	return nil
}

func certifiedPlanReceiptAssets(plan *CompiledRenderPlanV2) ([]CertifiedPlanReceiptAssetV1, error) {
	assets := make([]CertifiedPlanReceiptAssetV1, 0)
	for _, asset := range plan.Assets {
		if asset.Kind != "video" {
			continue
		}
		if asset.SourceCertificate == nil {
			if workerProbedFinalFragment(plan, asset) {
				// The receipt still binds this asset's exact SHA, size and signed
				// plan metadata through PlanSHA256. Worker 57 independently probes
				// the exact local bytes before packet-copy assembly.
				continue
			}
			return nil, fmt.Errorf("certified plan receipt: source certificate missing for asset %q", asset.AssetID)
		}
		certificateJSON, err := json.Marshal(asset.SourceCertificate)
		if err != nil {
			return nil, fmt.Errorf("certified plan receipt: encode source certificate %q: %w", asset.AssetID, err)
		}
		certificateHash := sha256.Sum256(certificateJSON)
		assets = append(assets, CertifiedPlanReceiptAssetV1{AssetID: asset.AssetID, AssetSHA256: asset.SHA256, CertificateSHA256: hex.EncodeToString(certificateHash[:])})
	}
	sort.Slice(assets, func(i, j int) bool { return assets[i].AssetID < assets[j].AssetID })
	return assets, nil
}

func workerProbedFinalFragment(plan *CompiledRenderPlanV2, asset AssetRefV2) bool {
	if plan == nil || !strings.HasPrefix(strings.TrimSpace(asset.AssetID), "final-fragment-") ||
		asset.SourceCertificate != nil || asset.Kind != "video" || asset.SizeBytes <= 0 || asset.FrameCount <= 0 || asset.DurationUS <= 0 ||
		!asset.FirstFrameKeyframe || !asset.ClosedGOP || asset.TimelineRevision != plan.TimelineRevision || asset.TimelineSHA256 != plan.TimelineSHA256 ||
		(strings.TrimSpace(asset.ExtradataSHA256) != "" && asset.ExtradataSHA256 != CanonicalVideoExtradataSHA256) {
		return false
	}
	profile, err := KnownCanonicalVideoProfileV1(plan.Output.ProfileID)
	if err != nil || asset.ProfileID != profile.StreamProfile() || asset.Width != profile.Width || asset.Height != profile.Height {
		return false
	}
	frames, exact := certifiedCFRFrameAtUS(asset.DurationUS, profile.FPSNum, profile.FPSDen)
	if !exact || frames != asset.FrameCount {
		return false
	}
	used := false
	for _, track := range plan.VideoTracks {
		for _, segment := range track.Segments {
			if segment.AssetID != asset.AssetID {
				continue
			}
			if segment.SHA256 != asset.SHA256 || segment.SourceInUS != 0 || segment.SourceDurationUS != asset.DurationUS || segment.FrameCount != asset.FrameCount {
				return false
			}
			used = true
		}
	}
	return used
}

func (r CertifiedPlanReceiptV1) signingPayload() ([]byte, error) {
	payload := certifiedPlanReceiptPayloadV1{
		Version: r.Version, ReceiptID: r.ReceiptID, PlanSHA256: r.PlanSHA256,
		ValidatorVersion: r.ValidatorVersion, Assets: append([]CertifiedPlanReceiptAssetV1(nil), r.Assets...),
		Validation: r.Validation, ExpiresAt: r.ExpiresAt, KeyID: r.KeyID,
	}
	sort.Slice(payload.Assets, func(i, j int) bool { return payload.Assets[i].AssetID < payload.Assets[j].AssetID })
	canonical, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("certified plan receipt: encode signing payload: %w", err)
	}
	return append([]byte("velox-certified-plan-receipt-v1\x00"), canonical...), nil
}
