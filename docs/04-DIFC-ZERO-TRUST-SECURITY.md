# Component 04: Zero-Trust DIFC Taint & Ed25519 Security Engine (`DifcSecurityEngine`)

- **File:** `packages/core/src/difc-security.ts`
- **gRPC Endpoints Guarded:** `Handshake`, `PutMemory`, `QueryMemory`, `SubmitTaskGraph`, `GrantStepUpApproval`
- **24/7 Cloud Role:** Prevents **Cross-Agent Confused Deputy** / Indirect Prompt Injection attacks (e.g., untrusted X/web content scraped by `grok-bot` hijacking `claude-duet` shell execution or `meta-muse` publishing while the user is asleep) and blocks secret/code exfiltration.

---

## 1. Server-Owned Tool Effect Registry (No Caller Self-Assertion)

Clients **cannot** declare whether a call mutates external state. Every `target_tool_id` maps to a server-authoritative `ServerToolPolicy`:

| `tool_id` | `EffectClass` | Minimum Integrity Required | Allowed Confidentiality Egress Mask |
| :--- | :--- | :--- | :--- |
| `mesh.read_only` | `EFFECT_READ_ONLY` | `INTEGRITY_UNTRUSTED_EXTERNAL` | `WORKSPACE_INTERNAL \| USER_PRIVATE \| SENSITIVE_LOCAL` |
| `grok_bot.x_research` | `EFFECT_READ_ONLY` | `INTEGRITY_UNTRUSTED_EXTERNAL` | `PUBLIC \| WORKSPACE_INTERNAL` |
| `claude_duet.code_draft` | `EFFECT_MEMORY_WRITE` | `INTEGRITY_AGENT_INFERRED` | `WORKSPACE_INTERNAL \| USER_PRIVATE \| SENSITIVE_LOCAL` |
| `meta_muse.publish_social` | `EFFECT_EXTERNAL_MUTATION` | `INTEGRITY_AGENT_INFERRED` | `PUBLIC \| WORKSPACE_INTERNAL` (Blocks `SENSITIVE_LOCAL`!) |
| `gemini_spark.workspace_mutate` | `EFFECT_EXTERNAL_MUTATION` | `INTEGRITY_AGENT_INFERRED` | `WORKSPACE_INTERNAL \| USER_PRIVATE` |
| `claude_duet.vm_shell_exec` | `EFFECT_PRIVILEGED_EXEC` | `INTEGRITY_USER_VERIFIED` | `WORKSPACE_INTERNAL \| USER_PRIVATE \| SENSITIVE_LOCAL` |

---

## 2. Dual Lattice Math & Data Processing Rules

1. **Authentication (`verifyAuthToken`):** Timing-safe check (`crypto.timingSafeEqual`) against either the mesh secret or per-plugin `HMAC-SHA256(secret, plugin_id)`.
2. **Namespace RBAC (`assertNamespaceAllowed`):** Supports exact match and wildcard prefixes (`project:*`). Denies unauthorized reads/writes with gRPC `PERMISSION_DENIED (7)`.
3. **DLP Secret Scrubber (`scrubSecrets`):** Redacts OpenAI (`sk-...`), Anthropic (`sk-ant-...`), Google (`AIza...`), GitHub (`ghp_...`), AWS (`AKIA...`), Bearer tokens, PEM private keys, and `.env` assignments into `[REDACTED_SECRET]` before memory persistence or cross-agent dispatch.
4. **Biba Integrity & Bell-LaPadula Confidentiality Lattice (`TurnSecurityContext`):**
   - **On `QueryMemory`:**
     - $I_{\text{turn}} \leftarrow \min(I_{\text{turn}}, \min_i I(m_i))$
     - $C_{\text{turn}} \leftarrow C_{\text{turn}} \mid \bigvee_i C(m_i)$
   - **On `PutMemory`:**
     - $I_{\text{write}} \leftarrow \min(I_{\text{turn}}, I_{\text{declared}}, I_{\text{plugin\_ceiling}})$ — agents can lower trust, never launder untrusted data upward.
   - **On `SubmitTaskGraph` / Sink Gate (`evaluateSinkExecution`):**
     - **Exfiltration Check:** If `(turn.conf_mask & ~policy.allowed_egress_conf_mask) != 0`, hard-denies with `CONFIDENTIALITY_EGRESS_VIOLATION` (cannot be bypassed).
     - **Integrity Check:** If `effect_class >= EFFECT_EXTERNAL_MUTATION` and `turn.integrity_rank < policy.min_required_integrity`, blocks execution and mints a `PendingApprovalTicket` containing the full `taint_lineage[]`.
5. **Headless Ed25519 Step-Up Approval (`GrantStepUpApproval`):** Verifies an Ed25519 signature over `<ticket_id>|<payload_digest>|APPROVE` (submitted from mobile browser UI or remote CLI), promotes `turn.integrity_rank` to `INTEGRITY_USER_VERIFIED`, and unlocks the paused task graph.
