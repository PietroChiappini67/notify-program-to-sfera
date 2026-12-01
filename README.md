# notify-program-to-sfera

Servizio Go installabile come **Windows Service** su Windows Server che ascolta il **Change Stream** (eventi `insert`) della collection MongoDB `T3_IS.program_requests`, trasforma il documento inserito e lo pubblica in modo affidabile su RabbitMQ SFERA (`amqps`, vhost `vsfera`, exchange `sfera.editorial-integration.events`, routing key `sfera.editorial-integration.virtual-migration.request`).

## Contratto del messaggio pubblicato

### Corpo (`application/json`, UTF-8)

A partire da `_id`, `date` e `programs[0]` del documento inserito in `T3_IS.program_requests`:

```json
{
  "id": "702edf6d-bb32-40a0-9d8a-23af685b633a",
  "dateTime": "2026-11-30T16:41:23.816Z",
  "corporateSerial": "704699",
  "duration": "00:48:10:05",
  "episodeNumber": 31,
  "notes": "",
  "title": "LA NOTTATANZA 2026",
  "titleEpisode": "LANCIO PT31 NOTTATANZA 20261130"
}
```

### Proprietà e Header AMQP

- **Exchange:** `sfera.editorial-integration.events` (il default exchange vuoto è rifiutato)
- **Routing key:** `sfera.editorial-integration.virtual-migration.request`
- **Delivery mode:** `Persistent` (`2`)
- **Flag `mandatory`:** `true` (se nessuna coda è collegata alla routing key, il broker restituisce `basic.return` e il messaggio **non** è considerato inviato)
- **Publisher Confirms:** attivi; un messaggio è considerato inviato **solo dopo** l'`ack` del broker e in assenza di `basic.return`
- **`contentType`:** `application/json`
- **`appId`:** `NotifyProgramRequest`
- **`messageId`:** nuovo UUID v4 generato a ogni tentativo di pubblicazione
- **Header `x-correlation-id`:** uguale a `id` (`_id` della richiesta)
- **Header `x-transaction-id`:** UUID v5 deterministico generato dal servizio a partire da `id` (rimane identico se la stessa richiesta viene ripubblicata)

## Persistenza del `resumeToken` e tolleranza ai guasti

- Il `resumeToken` del Change Stream MongoDB viene salvato atomicamente nel file indicato da `RESUME_TOKEN_FILE` (`resume_token.json`) **esclusivamente dopo la conferma positiva del broker**.
- In caso di errore di rete, NACK o mancato instradamento (`mandatory`), il servizio **non** avanza il `resumeToken`, riconnette il canale RabbitMQ con backoff esponenziale e ripubblica la richiesta con un nuovo `messageId` e lo stesso `x-transaction-id`.
- Se il servizio Windows viene fermato o riavviato, alla ripartenza riprende esattamente dall'ultimo `resumeToken` confermato senza perdere insert avvenuti durante il fermo.

## Configurazione (`.env`)

Tutti gli URL, credenziali e parametri risiedono nel file `.env` (vedere `.env-examples`).
I percorsi relativi (`RABBITMQ_CA_CERT`, `RESUME_TOKEN_FILE`, `LOG_FILE`) vengono risolti automaticamente rispetto alla cartella del file `.env`, così funzionano correttamente anche quando Windows SCM avvia l'eseguibile con working directory `C:\Windows\System32`.

```dotenv
MONGO_URI=mongodb://utente:password@host1:27017,host2:27017/?replicaSet=rs0&authSource=admin
MONGO_DATABASE=T3_IS
MONGO_COLLECTION=program_requests

RABBITMQ_HOST=
RABBITMQ_PORT=5671
RABBITMQ_USER=
RABBITMQ_PASSWORD=
RABBITMQ_VHOST=vsfera
RABBITMQ_TLS=true
RABBITMQ_CA_CERT=certs/prod.pem
RABBITMQ_EXCHANGE=sfera.editorial-integration.events
RABBITMQ_ROUTING_KEY=sfera.editorial-integration.virtual-migration.request

SERVICE_NAME=NotifyProgramToSfera
SERVICE_DISPLAY_NAME=Notify Program to SFERA
SERVICE_DESCRIPTION=Legge gli insert dal change stream MongoDB T3_IS.program_requests e li pubblica su RabbitMQ SFERA
RESUME_TOKEN_FILE=resume_token.json
LOG_FILE=notify-program-to-sfera.log
PUBLISH_TIMEOUT_MS=30000
RECONNECT_DELAY_MS=5000
```

## Compilazione

```powershell
go build -o notify-program-to-sfera.exe .
```

## Esecuzione da console (test/debug)

```powershell
.\notify-program-to-sfera.exe
# oppure specificando un file .env diverso:
.\notify-program-to-sfera.exe -env E:\Scripts\notify-program-to-sfera\prod.env
```

Premere `Ctrl+C` per un arresto ordinato.

## Installazione e gestione su Windows Server

Aprire **PowerShell come Amministratore** sul Windows Server:

```powershell
# 1. Compilare o copiare sul server: notify-program-to-sfera.exe, .env e la cartella certs\
# 2. Installare il servizio Windows (avvio automatico + recovery automatica su crash + Event Log)
.\notify-program-to-sfera.exe -env E:\Scripts\notify-program-to-sfera\.env install

# 3. Avviare il servizio
.\notify-program-to-sfera.exe -env E:\Scripts\notify-program-to-sfera\.env start

# 4. Verificare lo stato
.\notify-program-to-sfera.exe -env E:\Scripts\notify-program-to-sfera\.env status

# 5. Arrestare il servizio
.\notify-program-to-sfera.exe -env E:\Scripts\notify-program-to-sfera\.env stop

# 6. Disinstallare il servizio
.\notify-program-to-sfera.exe -env E:\Scripts\notify-program-to-sfera\.env uninstall
```

I log operativi vengono scritti sia nel file `LOG_FILE` (`notify-program-to-sfera.log`) sia nel **Windows Event Log** (sorgente `NotifyProgramToSfera` sotto *Registri di Windows > Applicazione*).

## Test

```powershell
go test -v ./...
```
