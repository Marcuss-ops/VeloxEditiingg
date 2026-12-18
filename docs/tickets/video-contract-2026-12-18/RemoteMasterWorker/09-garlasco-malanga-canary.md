# VC-09 — Canary Garlasco 06 e Malanga 01

Priorità: P0 · Producer 77 + Master 51 + Worker 57  
Stato: non eseguito; richiede Producer aggiornato e capability certificata.

## Sequenza per ciascun canary

1. Verificare capability M2M autenticata e certifier vivo su Worker 57.
2. Certificare SHA/size di tutte le sorgenti definitive e attendere readback
   `ready`.
3. Eseguire dry run completo; correggere segmenti indicati senza truncation.
4. Verificare firma e contenuto del plan receipt.
5. Inviare PREPARE con chiave idempotente stabile e verificare nessun doppio job
   dopo timeout/retry.
6. Eseguire assembly Worker 57, probe output indipendente e conferma delivery
   Google Drive.
7. Confrontare frame count, durata, hash, tracce e timeline con il piano e con
   il file consegnato. Registrare tempi per fase.

## Matrice

| Canary | Origine | Stato |
|---|---|---|
| Garlasco 06 | job/asset reali da identificare nel Producer 77 | non avviato |
| Malanga 01 | job/asset reali da identificare nel Producer 77 | non avviato |

## Accettazione

Entrambi completano pipeline e consegna Drive verificata; nessun mismatch di
frame/timeline; digest dell'output coincide con receipt di delivery. Insieme
positivo, ripetere almeno un canary con retry dopo timeout e uno con processo
Worker riavviato in un confine recovery sicuro. Il nome episodio da solo non è
identità sufficiente: conservare gli ID e gli SHA effettivamente usati.

