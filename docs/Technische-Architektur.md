# SMUBot 2.0 – Technische Architektur und lokale Tests

**Entwurf 0.2 · 27.12.2026** · [Entwicklungsregeln](../AGENTS.md) · [API-Vertrag](API-Grundkonzept.md)

## 1. Was heute lokal funktioniert

Im Projektverzeichnis unter Windows benötigen die folgenden Befehle Python 3.12 und Git. Sie verwenden weder den vServer noch dessen Konfiguration. Die erste Prüfung arbeitet mit den aktuellen Dateien. Die übrigen Befehle arbeiten mit **committeten** lokalen Git-Ständen, ohne Branchwechsel oder Pull.

```powershell
py -3.12 tools/check.py
py -3.12 tools/legacy_tests.py --ref main
```

| Werkzeug | Reichweite |
|---|---|
| [check.py](../tools/check.py) | JSON-Beispiele, Links, doppelte Routen, Aktionsnamen, ausgewählte Berechtigungen und die Indizes des [Datenbankentwurfs](Datenbankmodell-Backend.md) auf minimalen Tabellen im Arbeitsspeicher. Keine laufende API erforderlich. |
| [legacy_tests.py](../tools/legacy_tests.py) ohne Option | Exportiert eine Positivliste aus einem Git-Stand in einen temporären Ordner, prüft Python-Syntax und zählt Testmethoden. Führt keine Anwendung aus. |
| `--ui` | Führt die eigenständigen Prüfungen der statischen Webdateien nur bei Revisionen mit entsprechenden Tests aus. Auf main fehlen diese Tests. Kein Browser, keine Datenbank. Nur für vertrauenswürdige Revisionen verwenden. |
| `--docker` | Baut ein separates [Testimage](../tools/legacy.Dockerfile) und startet die v1-Unittests in einem Wegwerfcontainer. Benötigt eine laufende lokale Linux-Engine und beim ersten Build Zugriff auf Image-Registry und Python-Pakete. |

### Vollständige v1-Tests

Docker Desktop im Linux-Modus starten. Unter Windows verwendet das Werkzeug explizit den lokalen Kontext `desktop-linux`. Vor dem ersten Start prüfen, ob lokal konfigurierte andere Container automatisch starten würden. Die Testbefehle starten keinen Compose-Stack.

```powershell
docker --context desktop-linux info --format '{{.ServerVersion}}'
py -3.12 tools/legacy_tests.py --ref main --docker
```

Nur bekannte Projektstände testen. Der Build erhält ausgewählte Dateien aus Git. Der Testprozess läuft ohne Netzwerk, Host-Mounts oder veröffentlichte Ports. Nur `/data` und `/tmp` sind als flüchtige Schreibbereiche vorgesehen. Das Image bleibt lokal für weitere Läufe. Der Container wird entfernt. Der Testprozess meldet Fehler über den Exitcode.

**Wichtig für den Bestand.** Auf main öffnet `backend_app.py` beim Import `/data/db.sqlite`. Tests wie `_wipe_db()` leeren Tabellen. Die `docker-compose.yml` von main bindet `/mnt/alpenbot/data` ein. Weder diese Compose-Datei noch `run.sh` oder ein ungezielter lokaler Testlauf sind für die Isolation geeignet.

## 2. Entwicklungsbasis main

Der [Abgleich mit main](SMUBot-v2.md) bezieht sich auf `37928fa`. Dieser Stand enthält 40 Testmethoden. Immer die Referenz explizit übergeben, solange der Arbeitsbaum auf einem anderen Branch steht. Die Portainer-Referenz und der tatsächlich eingesetzte Stand sind separat zu prüfen.

Für den ersten Integrationsversuch den vorhandenen TwitchIO-Eingang über EventSub-WebSocket zugrunde legen. Die SMUBot-API liefert weiterhin SSE an ihre Clients. Es handelt sich um zwei getrennte Verbindungen. Keine zusätzliche Webhook- oder Conduit-Infrastruktur aus dev voraussetzen. Vor der Bot-Implementierung die Bereitstellung des Twitch-Zugangs für den zentralen Prozess klären.

## 3. Twitch lokal testen

**Standardweg ohne CLI.** Für v2 bekommt jeder Anbieter eine Schnittstelle. Automatische Tests ersetzen sie durch feste Antworten für Moderation, Sub-Status, fehlende Scopes, Ablauf einer Freigabe und Netzfehler. Eingehende Ereignisse werden als synthetische Nutzdaten injiziert. Dieselbe Nachrichten-ID zweimal senden und genau eine Buchung prüfen. Die Testkonfiguration darf nie selbstständig auf echte Twitch-Endpunkte ausweichen.

**Optionaler Twitch-Mock.** Die [Twitch CLI](https://dev.twitch.tv/docs/cli/) kann über den Windows-PATH verfügbar sein. Keine ausführbare Datei, Twitch-Secrets oder generierten Mock-Daten im Repository speichern. In einem separaten Terminal und Arbeitsordner außerhalb des Projekts ausführen:

```powershell
twitch mock-api start -p 18080
```

Im Projektordner prüft der folgende Befehl nur die Erreichbarkeit und Struktur der lokalen Testantwort. Er gibt keine Testzugangsdaten aus.

```powershell
py -3.12 tools/check_twitch_mock.py
```

Der [Mock-Datenserver](https://dev.twitch.tv/docs/cli/mock-api-command/) stellt Helix unter `http://127.0.0.1:18080/mock` bereit. Der geplante v2-Adapter erhält diese Basisadresse nur im lokalen Profil. Die vorhandenen v1-Adressen sind fest im Code verankert. Das Starten der CLI allein leitet keine Anwendung um. Der isolierte v1-Container bleibt offline.

**EventSub separat prüfen.** Für den Chat-Eingang von main eignet sich der [WebSocket-Testserver der Twitch CLI](https://dev.twitch.tv/docs/cli/websocket-event-command/). Erst nach Anbindung des lokalen Adapters Verbindung, Abbruch, Neuverbindung und wiederholte Nachrichten prüfen. Ein öffentlicher Webhook ist für diesen Test nicht erforderlich.

## 4. Zielstruktur für v2

Ein Python-Backend in einem Prozess mit FastAPI, SQLAlchemy 2, SQLite und Alembic genügt für den Einstieg. Python 3.12 entspricht den vorhandenen Containerbildern. Die folgenden Pfade sind geplant.

| Pfad | Zuständigkeit |
|---|---|
| `backend/main.py` | `create_app(settings, providers)`, Lebenszyklus und Abhängigkeiten |
| `backend/core/` | Konfiguration, Zugriff, Fehler, Zeit und Protokollierung |
| `backend/api/v2/` | HTTP-Routen und Ein-/Ausgabeformate je Fachbereich |
| `backend/services/` | Kanal, Session, Queue, Katalog, Punkte, Ereignisse und Transaktionen |
| `backend/db/` | Modelle, Datenzugriff, Verbindungsverwaltung und versionierte Alembic-Migrationen |
| `backend/integrations/` | Twitch OAuth, Helix, EventSub, Nachrichtenversand und YouTube |
| `tests/backend/` | Getrennte Unit-, API-, Migrations- und Integrationstests ohne v1-Import |
| `deploy/` | Separate lokale und serverseitige v2-Konfigurationen |

**Abhängigkeiten.** Beim ersten Implementierungsschritt v2 als eigenes Python-Projekt mit `pyproject.toml`, lokalem `.venv` und eingechecktem `uv.lock` anlegen. Laufzeitpakete von pytest, HTTPX und Ruff für Tests und Qualitätsprüfungen trennen. Die v1-Anforderungsdateien bleiben unabhängig. Testläufe erhalten je Test eine eigene temporäre SQLite-Datei für mehrere Verbindungen. Fremdschlüssel auf jeder Verbindung aktivieren.

**Daten und Fehler.** Der Dienst führt eine Schreibtransaktion pro Aktion. Fremdaufrufe und Wiederholungswartezeiten liegen außerhalb der Transaktion. Bei Fehlern gemeinsam zurückrollen. Fehler per stabilem Code und technischer Referenz zurückgeben. Betriebslogs enthalten Zeit, Referenz, Kanal, Aktion, Laufzeit und Ergebnis. Keine Cookies, Tokens oder kompletten Chatnachrichten protokollieren.

**Lokale Profile.** Für die erste API-Entwicklung Python direkt auf Windows und nur `127.0.0.1:17070` nutzen. Das erleichtert Debugging und den Zugriff auf die optionale CLI. Ein späterer lokaler Docker-Test prüft zusätzlich Image, Migrationen und Startverhalten unter Linux. Jede Umgebung erhält einen eigenen Datenbankpfad. Konfiguration für v2 explizit laden und keine v1-Umgebungsdateien automatisch übernehmen.

## 5. Von lokalen Tests nach Portainer

| Stufe | Zweck und Grenze |
|---|---|
| Lokal | Entwurfsprüfungen und später v2-Tests mit synthetischen Daten. Kein Produktionszugriff. |
| GitHub Actions | Der [Workflow](../.github/workflows/backend-checks.yml) prüft nach Aufnahme ins Repository Pull Requests oder einen manuellen Lauf mit Python 3.12. Keine Veröffentlichung und kein Deployment. Später v2-Tests und Image-Build ergänzen. |
| Separater Teststack | Erst für echte Twitch-Anmeldung, Chat-Zustellung und Plesk-Proxy. Eigener Stack, Hostname, Ports, Volume, Twitch-Testanwendung, Bot-Konto und Testkanal. Nur Testdaten. |
| Produktion | Erst nach Freigabe eines geprüften Commits. Separates Volume und eigene Secrets. Vor dem Wechsel Sicherung und Wiederherstellung an einer Kopie prüfen. |

In [Portainer](https://docs.portainer.io/user/docker/stacks/add) je Stack Git-Referenz, Compose-Pfad, Aktualisierung per Polling oder Webhook und eingebundene Datenpfade erfassen. Für die Freigabe vorzugsweise ein unveränderliches Image je Commit verwenden. Plesk leitet den Testhost nur zum Teststack. SSE dort auf sofortige Zustellung ohne Proxy-Pufferung prüfen. Rückfall mit vorherigem Image und dazu passender Datenbanksicherung einplanen.

**Erster v2-Meilenstein.** Mit einem Backend-Grundgerüst beginnen. Eine leere temporäre Datenbank migrieren, `GET /api` und `GET /api/v2/system/status` ohne Twitch testen und den gleichen Stand im lokalen Linux-Container prüfen. Erst danach die erste fachliche Session implementieren.
