package pipeline

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
)

// ContractVersionHeader carries the Producer<->Master contract version.
// The Master echoes it on every response and fails closed with a typed
// error (never a generic 404) when the Producer speaks an unsupported
// version.
const ContractVersionHeader = "X-Velox-Contract-Version"

// MasterContractVersion is the contract version served by this Master.
const MasterContractVersion = "v1"

// supportedContractVersions are the wire versions accepted from Producers.
// The empty header is accepted for backward compatibility with Producers
// deployed before the header existed.
var supportedContractVersions = map[string]bool{
	"v1": true,
	"1":  true,
}

// ContractVersionMiddleware enforces the contract-version handshake on the
// Producer-facing routes (PREPARE / FINALIZE / prewarm / capabilities).
func (h *Handlers) ContractVersionMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Header(ContractVersionHeader, MasterContractVersion)
		requested := strings.TrimSpace(c.GetHeader(ContractVersionHeader))
		if requested == "" || supportedContractVersions[strings.ToLower(requested)] {
			c.Next()
			return
		}
		codeVersion := ""
		supported := []string{MasterContractVersion}
		if h != nil && h.cfg != nil {
			codeVersion = h.cfg.Workers.CodeVersion
		}
		c.AbortWithStatusJSON(http.StatusPreconditionFailed, gin.H{
			"ok":                          false,
			"error":                       "unsupported_contract_version",
			"message":                     "Producer contract version " + requested + " is not supported by this Master; upgrade the Producer or deploy a compatible Master",
			"requested_contract_version":  requested,
			"supported_contract_versions": supported,
			"master_contract_version":     MasterContractVersion,
			"master_version":              codeVersion,
		})
	}
}
