# VX-11 | P2 — Escludere transcript e prevenire commit accidentali

**Stato:** OPEN — remediation proposta, non implementata. **Baseline:** `6bee2829`. Scope e gate: [indice](00-INDEX.md).

## Evidenza
Report: due file untracked in root, circa 200 MB, pattern cacodex-session-*.md e codex-session-*.md; .gitignore esaminato include log e scratch ma non questi pattern nella porzione consultata. Verificare l'intero file e git check-ignore sul checkout prima di modificare.
## Implementazione
1. `git status --short`, `git check-ignore -v -- codex-session-example.md cacodex-session-example.md` e `git ls-files -- '*-session-*.md'`; non leggere/condividere transcript potenzialmente contenenti segreti.
2. Aggiungere regole root-anchored /codex-session-*.md e /cacodex-session-*.md se non già coperte, preferire output in .velox/session-logs/ (già ignorato) con permessi restrittivi e retention documentata. Non usare *.md globale; mantenere docs/tickets versionati.
3. Guard precommit/CI staged file size e transcript pattern con allowlist per asset/fixture approvate; controllare solo nomi e size, non stampare secret. Se transcript già committato, escalation al maintainer per secret rotation/history remediation separata; niente force-push o delete automatico.
## DoD
git check-ignore per entrambi, docs/tickets non ignorati, git status pulito rispetto ai transcript lasciati intatti, fixture guard positivo/negativo. Nessuna modifica runtime/deploy.
