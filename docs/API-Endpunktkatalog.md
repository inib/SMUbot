# SMUBot 2.0 – API-Spezifikation, Teil B

**Endpunktkatalog · Entwurf 0.3 · 27.12.2026**

Dieser Entwurf ergänzt [Teil A](API-Grundkonzept.md), das [Pflichtenheft](Pflichtenheft-Backend.md) und das [Datenbankmodell](Datenbankmodell-Backend.md). Er beschreibt den geplanten Backend-Vertrag. Beispiele verwenden gekürzte Antworten. Die bestehende [API-Dokumentation](backend_api.md) beschreibt den bisherigen Stand.

## 1. Leseschlüssel

- **Basis** ist `https://api.example.org/api/v2`. Nur der Einstieg `GET /api` liegt außerhalb dieser Version. In den Tabellen steht `C` für `/channels/{channel_id}` und `S` für `C/sessions/{session_id}`. `E` steht für `S/queue/{entry_id}`. ID-Werte sind Zeichenketten.
- **Zugriff** bezeichnet die erforderliche Rolle oder Aktion. `Lesen` folgt der Kanalsichtbarkeit. `Konto` verlangt eine Twitch-Anmeldung, `Inhaber` den Eigentümer des Zielkanals, `Betrieb` den separat geschützten Betreiberzugang und `Bot` den zentralen serverseitigen Bot. Die Aktionsnamen aus Abschnitt 2 gelten für berechtigte Personen und ausdrücklich freigegebene Dienste.
- **Eingaben** sind bei GET Abfrageparameter, sonst JSON-Felder. `?` kennzeichnet optionale Eingaben. `–` bedeutet keine weiteren Eingaben. Listen nutzen `first` und `after` wie in Teil A. `[]` kennzeichnet eine Liste.
- **Erfolg** bezeichnet den Inhalt von `data`. Standard ist 200. 201 liefert zusätzlich `Location`, 204 hat keinen Körper. Die Spalte „Ereignis“ bezeichnet den Typ nach erfolgreicher Änderung. Unveränderte Daten erzeugen keine zweite Meldung.
- **Fehler** ergänzen die allgemeinen Fehler aus Teil A. Immer möglich sind fehlender Zugang (401), fehlendes Recht (403), unbekanntes oder verborgenes Ziel (404), ungültige Eingabe (400/422), Überlastung (429) und nicht verfügbare Dienste (503). Fachkonflikte ergeben 409, sofern nicht anders angegeben.
- **Wiederholung** folgt Teil A. Fachliche POST-, PUT-, PATCH- und DELETE-Aufrufe verlangen `Idempotency-Key`. Organisatorische Vorgänge ohne Kanal verwenden Akteur und globalen Namensraum. Fehlender Schlüssel ergibt `400 IDEMPOTENCY_KEY_REQUIRED`. Anmeldung, Logout, OAuth-Rücksprung und reine Lesezugriffe sind ausgenommen. Geheimnisse werden nie in dauerhaft gespeicherten Ergebnissen wiedergegeben.

## 2. Zugriff und automatische Einrichtung

### Sichtbarkeit

| Kanal | Im Verzeichnis | Über Direktlink | Mit passender Berechtigung |
|---|---|---|---|
| `public` | Ja | Lesbar | Lesbar |
| `unlisted` (Standard) | Nein | Lesbar | Lesbar |
| `private` | Nein | Ohne Recht 404 | Lesbar |

`GET /channels` listet immer nur öffentliche Kanäle. `GET /me` liefert die eigenen Zuordnungen unabhängig von der Sichtbarkeit. Listen, Suchtreffer, Ereignisse und Archive prüfen denselben Zugriff. Ein eigener Link zu einem privaten Kanal erteilt keine Berechtigung. SMUBot-Overlays nutzen anonyme Aufrufe ohne Anmeldecookies oder Dienstschlüssel. Für `private` sind sie nicht verfügbar. Beim Wechsel auf `private` beendet das Backend die anonymen Ereignisverbindungen. Die Overlay-Anzeige muss die zuletzt geladenen Daten bei verweigertem Neuabruf ausblenden. Schlüssel in der URL sind ausgeschlossen.

### Zentrale Tools

| Feste Anbindung | Zugriff | Grenze |
|---|---|---|
| `chatbot` | Alle registrierten Kanäle, Status, Queue, Katalog, persönliche Abfragen und Chataktionen im Auftrag des Absenders | Backend prüft den Absender und dessen Rechte. Keine eigenständige Kanal- oder Schlüsselverwaltung. |
| `queue_panel` | Alle vorgesehenen Verwaltungsfunktionen für Inhaber und Moderation | Jede Aktion erfordert die passenden Rechte der angemeldeten Person im gewählten Kanal. |
| `admin_panel` | Systemkonfiguration, Einrichtung, Dienststatus und Betriebsprotokolle | Ausschließlich über den geschützten Betreiberzugang. Keine automatische Queue-Bedienung. |

Die Registrierung legt alle drei Zuordnungen in derselben Transaktion an. Jeder Kanal erhält jede Zuordnung genau einmal, auch bei der Bestandsmigration. Für die Zuweisungen existieren ausschließlich Leserouten. Kein Kanal darf ihre Rechte ändern, sie deaktivieren oder durch einen externen Schlüssel ersetzen. Der Betreiber verwaltet die zentralen Zugangsdaten unabhängig von den festen Profilen.

Der zentrale Bot nutzt eine vom Betreiber bereitgestellte Dienstidentität im Authorization-Header. Er liest seine Kanalzuordnungen beim Start und regelmäßig im Betrieb über `GET /bot/channels`. So findet er neue Kanäle ohne Neustart. Die Panels beziehen ihre Zugriffe über `GET /me` bzw. `GET /admin/context`. Weder ein entzogenes Twitch-Recht einer Person noch eine vorübergehend fehlende Twitch-Freigabe entfernt die zentralen Zuordnungen.

**Bot im Auftrag eines Benutzers.** Bei Chataktionen übermittelt nur der authentifizierte zentrale Bot den von Twitch bestätigten Absender im Header `X-Actor-Twitch-Id`. Das Backend ermittelt dessen Rechte. Zuschauer dürfen eigene Wünsche anlegen, entfernen, priorisieren und eigene Punkte lesen. Moderationsaktionen erfordern Inhaber- oder Moderatorstatus. Die Vorgangsidentität umfasst Bot und Absender. Andere Clients dürfen diesen Header nicht setzen. Der spätere direkte Zuschauerzugriff über die Weboberfläche bleibt außerhalb dieser Version.

### Externe Schlüssel und Aktionen

Inhaber und Moderation haben dieselben Rechte für Queue, Sessions, Songkatalog, Playlists und persönliche Punktekonten. Dazu zählen das Sperren von Songs, die Pflege privater Playlists und begründete Punktekorrekturen. Kanalregeln, automatische Vergabesätze, Sichtbarkeit, Overlay-Konfiguration, Toolzugänge und Kanallöschung bleiben dem Inhaber vorbehalten. Nur explizit vergebene Aktionsnamen gelten für externe Schlüssel. Es gibt keine Platzhalterrechte und keine automatische Erweiterung bei neuen Endpunkten.

| Aktionen | Persönlicher Zugriff | Extern vergebbar |
|---|---|---|
| `channel.read` | Inhaber und Moderation, zusätzlich öffentliche Leseregel | Ja, auch für private Kanäle |
| `sessions.start`, `sessions.close`, `queue.mode` | Inhaber und Moderation | Ja |
| `requests.create`, `requests.remove`, `queue.clear` | Inhaber und Moderation | Ja |
| `queue.prioritize`, `queue.demote`, `queue.move`, `queue.skip`, `queue.play`, `queue.undo` | Inhaber und Moderation | Ja |
| `songs.write`, `playlists.write` | Inhaber und Moderation | Ja |
| `users.read`, `stats.read`, `points.read` | Inhaber und Moderation | Ja |
| `points.adjust` | Inhaber und Moderation | Ja, nur nach gezielter Freigabe |
| `events.submit` | Inhaber | Ja, nur für autorisierte Ereignisquellen |
| `settings.write`, `keys.manage`, `channel.delete` | Nur Inhaber | Nein |

Für Werkzeuge mit Lese- und Schreibbedarf werden beide Rechte vergeben. Ein Schreibrecht schaltet keine privaten Listen frei. Die Schlüsselverwaltung liefert die gültigen Aktionen aus dem Backend.

## 3. Einstieg, Anmeldung und Betreiber

| Methode und Pfad | Zugriff | Eingabe | Erfolg | Besonderheit / Fehler |
|---|---|---|---|---|
| `GET /api` | Alle | – | Versionen, Links, Bereitschaft | Auch vor Einrichtung |
| `GET /openapi.json` | Alle | – | OpenAPI-Dokument | Direktes JSON ohne Hülle |
| `GET /system/status` | Alle | – | `ready, version` | Keine geheimen Einstellungen |
| `GET /auth/login` | Alle | `return_to?` | 302 zu Twitch | Nur erlaubtes Rücksprungziel |
| `GET /auth/callback` | OAuth | `code, state` oder OAuth-Fehler | 303 zur Anwendung, Cookie | 400 `INVALID_STATE`, 403 `CONSENT_DENIED` |
| `GET /me` | Konto, Dienst oder Bot | – | Akteur, Kanäle, Aktionen, bei Cookie auch CSRF-Token | 401 `REAUTH_REQUIRED` |
| `POST /auth/logout` | Konto | – | 204, Cookie löschen | Wiederholung ohne Anmeldung ebenfalls 204 |
| `GET /admin/context` | Betrieb | – | Betreiberkontext, CSRF-Token | Keine Twitch-Anmeldung |
| `GET /admin/config` | Betrieb | – | Konfiguration ohne Geheimnisse, ETag | Vor Einrichtung verfügbar |
| `PATCH /admin/config` | Betrieb | App-ID, Secret, Redirects, Scopes jeweils optional | Bereinigte Konfiguration | `If-Match`, 422 `INVALID_CONFIG` |
| `POST /admin/bot/authorization` | Betrieb | – | 201 mit einmaliger Anmelde-URL | `SETUP_REQUIRED`, Rückkehr über gebundenen OAuth-Vorgang |
| `GET /admin/services` | Betrieb | `channel_id?` | Dienststatus[] | Einschließlich fehlender Anbindungen |
| `GET /admin/logs` | Betrieb | `service?, level?, since?` | Bereinigte Logzeilen[] | Keine Token oder Schlüssel |
| `GET /bot/channels` | Bot | – | Zugeordnete Kanäle mit Twitch-ID und Verbindungsstatus[] | Auch private Kanäle |
| `PUT /bot/channels/{channel_id}/status` | Bot | `active, error?` | Aktualisierter Status | Vollersatz, identische Meldung ohne weitere Wirkung |

Anmeldung und Kanalregistrierung sind getrennt. Eine Person kann sich ausschließlich für Moderation anmelden. Das Betreiber-Panel verwendet für die Bot-Autorisierung einen eigens gebundenen Vorgang. Der Callback speichert die Bot-Freigabe serverseitig und wechselt dabei keine persönliche Anmeldung.

## 4. Kanäle, Einstellungen und Zugänge

| Methode und Pfad | Zugriff | Eingabe | Erfolg | Ereignis / besonderer Fehler |
|---|---|---|---|---|
| `GET /channels` | Alle | `search?` | Öffentliche Kanalübersichten[] | – |
| `POST /channels` | Konto | – | 201 Kanal und feste Anbindungen | `channel.created`, `CHANNEL_EXISTS` |
| `GET C` | Lesen | – | ID, Anzeigename, freigegebene Links | 404 bei verborgenem Ziel |
| `GET C/state` | Lesen | – | Session oder null, Annahme, Queue, nächster Eintrag oder null, Ereignis-ID | Keine aktive Session ist ein gültiger Zustand |
| `GET C/settings` | Inhaber | – | Einstellungen und ETag | – |
| `PATCH C/settings` | `settings.write` | Teilmenge der Einstellungen | Einstellungen und neuer ETag | `settings.updated`, `If-Match`, 422 `INVALID_QUEUE_MODE` |
| `GET C/rewards` | Inhaber | – | Vergaberegeln und ETag | – |
| `PATCH C/rewards` | `settings.write` | Regeln nach Ereignistyp | Regeln und neuer ETag | `rewards.updated`, `If-Match`, 422 `INVALID_RATE` |
| `GET C/integrations` | Inhaber | – | Feste Anbindungen mit `managed=true`, delegierbare Aktionen | Keine Geheimnisse |
| `GET C/keys` | `keys.manage` | – | Externe Schlüsselmetadaten[] | Zentrale Tools ausgeschlossen |
| `POST C/keys` | `keys.manage` | `label, permissions[]` | 201 Metadaten und einmaliges Geheimnis | `key.created`, 422 `PERMISSION_NOT_DELEGABLE` |
| `PATCH C/keys/{key_id}` | `keys.manage` | `label?, permissions?` | Metadaten | `key.updated`, `KEY_REVOKED` |
| `DELETE C/keys/{key_id}` | `keys.manage` | – | 204, sofortiger Widerruf | `key.revoked` |
| `GET C/deletion-preview` | Inhaber | – | Betroffene Datenmengen, Kanal-ID und ETag | Kein Löschen |
| `DELETE C` | `channel.delete` | `If-Match` aus Vorschau, `X-Confirm-Channel` mit Kanal-ID | 204 | 412 bei überholter Vorschau, 422 ohne Bestätigung |

**Kanallöschung.** Das Bestätigungsfeld muss der Ziel-ID entsprechen. Nach der Löschung sind die kanalgebundenen Nachweise und Berechtigungen entfernt. Eine Wiederholung erhält 404 und hat keine weitere Wirkung.

**Registrierung.** Der Kanal wird aus der bestätigten Twitch-Identität des Inhabers ermittelt. Es gibt keine frei angebbare Inhaber-ID. Bei fehlender Freigabe folgt `401 REAUTH_REQUIRED`. Erfolgreiches `POST /channels` ergibt beispielsweise:

```json
{
  "data": {
    "id": "17",
    "name": "itsALPINE",
    "visibility": "unlisted",
    "session_id": null,
    "managed_apps": ["chatbot", "queue_panel", "admin_panel"]
  }
}
```

Der Aufruf erzeugt weder eine aktive Session noch einen externen Schlüssel. Eine Wiederholung mit identischer Vorgangs-ID liefert das bisherige Ergebnis. Eine zweite eigenständige Registrierung desselben Kanals gibt `409 CHANNEL_EXISTS` zurück.

**Einstellungen.** Änderbar sind `visibility`, `allow_priority`, `max_open_requests`, `max_priority_per_session` und `point_cap`. `queue_mode` wird über die Queue bedient. Kombinierte Änderungen des Inhabers dürfen den Modus atomar mitsetzen, damit beim Abschalten von Prio kein ungültiger Zwischenstand entsteht. Die Vergaberegeln enthalten je Typ Schwelle und Satz. Ein Beispiel für Gift Subs ist `{"gift_sub":{"rate":"0.2"}}`.

**Beispiel für einen isolierten Streamer.bot-Zugang** über `POST C/keys`

```json
{
  "label": "Streamer.bot am Schlagzeug",
  "permissions": ["channel.read", "queue.play", "sessions.start", "sessions.close"]
}
```

Dieser Zugang kann keine Punkte verändern. Bei erneuter Zustellung der Schlüsselerstellung enthält die Antwort nur Metadaten und `secret_available=false`. Geht die erste Antwort verloren, wird der Schlüssel widerrufen und neu erstellt. Eine zentrale App-ID ist niemals eine externe Schlüssel-ID. Eine Änderung über die Schlüsselrouten scheitert mit 404.

## 5. Sessions und Queue

| Methode und Pfad | Zugriff | Eingabe | Erfolg | Ereignis / besonderer Fehler |
|---|---|---|---|---|
| `GET C/sessions` | Lesen | `from?, to?` | Sessions[] | Neueste zuerst |
| `POST C/sessions` | `sessions.start` | – | 201 Session mit Zahl der Übernahmen | `session.started`, `SESSION_ALREADY_ACTIVE` |
| `GET S` | Lesen | – | ID, Start, Ende, Status | 404 bei falschem Kanal |
| `POST S/close` | `sessions.close` | `policy` | Abschluss mit Anzahl Übernahmen und Erstattungen | `session.closed`, `SESSION_CLOSED` |
| `PUT S/queue/mode` | `queue.mode` | `mode` | Annahmestatus | `queue.mode_changed`, 422 `INVALID_QUEUE_MODE` |
| `GET S/queue` | Lesen | `state?` | Geordnete Einträge[] | Aktiv standardmäßig offen, Archiv mit Abschlussstand |
| `POST S/requests` | `requests.create` | Request laut Abschnitt 6 | 201 Queue-Eintrag | `request.added`, ggf. `request.prioritized` |
| `GET E` | Lesen | – | Eintrag mit Request und Song | 404 `ENTRY_NOT_FOUND` |
| `POST S/queue/clear` | `queue.clear` | `expected_event_id` | Anzahl entfernt und erstattet | `queue.cleared`, `QUEUE_CHANGED` |
| `DELETE E` | `requests.remove` | – | 204 | `request.removed`, `ENTRY_NOT_OPEN` |
| `POST E/prioritize` | `queue.prioritize` | `source` | Aktualisierter Eintrag | `request.prioritized`, `ALREADY_PRIORITY` |
| `POST E/demote` | `queue.demote` | – | Aktualisierter Eintrag | `request.demoted`, `NOT_PRIORITY` |
| `POST E/move` | `queue.move` | `direction` aus `up / down` | Eintrag mit Position | `queue.reordered`, `ENTRY_NOT_OPEN` |
| `POST E/skip` | `queue.skip` | – | Eintrag am Ende der Gruppe | `queue.reordered`, `ENTRY_NOT_OPEN` |
| `POST E/played` | `queue.play` | Bei `top` zusätzlich `expected_entry_id` | Wiedergabe mit Eintrags-ID und Spielzeit | `request.played`, `QUEUE_CHANGED` |
| `POST E/undo-played` | `queue.undo` | `playback_id` | Wieder geöffneter Eintrag | `request.playback_reverted`, `SONG_ALREADY_OPEN` |

**Drei IDs haben verschiedene Aufgaben.** `song_id` bezeichnet den Katalogeintrag, `request_id` den ursprünglichen Wunsch und `entry_id` den Queue-Eintrag in genau einer Session. Alle Queue-Änderungen adressieren den Eintrag. Ein übernommener Wunsch behält seine Request-ID, erhält aber eine neue Eintrags-ID. Alte URLs können dadurch keine neue Session verändern.

**Auswahl.** `GET E` akzeptiert neben einer ID die vier Schlüsselwörter `top`, `last`, `previous` und `random`. Sie liefern die erste offene Prio, den zuletzt eingegangenen offenen Wunsch, die zuletzt gültige Wiedergabe oder einen zufälligen offenen normalen Wunsch. Kein Treffer ergibt `404 NO_MATCHING_ENTRY`. Nur `POST S/queue/top/played` akzeptiert zusätzlich ein Schlüsselwort beim Schreiben und verlangt die zuvor gelesene Eintrags-ID. Für alle anderen Änderungen wird die konkrete ID aus dem Leseergebnis verwendet. Verschieben und Überspringen bleiben innerhalb der Prio- bzw. Normalgruppe.

**Grenzen.** Änderungen setzen eine aktive Zielsession voraus. Ein falscher Bezug ergibt `SESSION_CHANGED`. `open`, `closed` und `priority_only` betreffen ausschließlich die Annahme. Der Modus bleibt nach Abschluss gespeichert. `clear` entfernt nur offene Einträge und beendet keine Session. Die Rücknahme einer Wiedergabe korrigiert die Statistik ohne erneute Punktebuchung.

**Abschluss.** `POST /channels/17/sessions/81/close` mit `{"policy":"carry_normal"}` oder `{"policy":"archive_all"}` verlangt eine ausdrückliche Auswahl. Nur offene normale Wünsche dürfen übernommen werden. Offene bezahlte Prios werden bei beiden Varianten genau einmal erstattet. Die Archivansicht bleibt erhalten. Der Aufruf startet keine Folgesession.

## 6. Request anlegen und priorisieren

`POST /channels/17/sessions/81/requests` akzeptiert je eine der folgenden Alternativen. Alle Quellen durchlaufen dieselben fachlichen Prüfungen.

| Feld | Erlaubte Eingabe |
|---|---|
| `selection` | Genau eine Variante aus der folgenden Tabelle |
| `requester` | Bestätigter Absender des zentralen Bots, autorisierte Konto-ID oder freier Anzeigename. Keine vom Client gemeldeten Rollen. |
| `priority` | `none` (Standard), `viewer` für Gratisvorteil oder Punkte des bestätigten Absenders, `moderation` für eine kostenlose moderative Entscheidung mit `queue.prioritize` |

| Auswahl | Beispiel für `selection` |
|---|---|
| Katalog | `{"song_id":"44"}` |
| Titel mit optionalem Link | `{"artist":"White Creek","title":"Probe","url":"https://example.org/song"}` |
| YouTube-Link | `{"youtube_url":"https://www.youtube.com/watch?v=VIDEO_ID"}` |
| Bestimmter Listeneintrag | `{"playlist_id":"6","item_id":"25"}` |
| Zufall aus einer Playlist | `{"playlist_id":"6","random":true}` |
| Zufall nach Stichwort | `{"keyword":"rock","random":true}` |

**Übernahme des bisherigen Zufallsbefehls.** Vorschlag für `!random` ohne Argument ist `{"selection":{"keyword":"default","random":true}}`. Bei mehreren passenden Listen werden zulässige Songs vor dem Ziehen nach Song-ID zusammengefasst. Für ein unbekanntes explizites Stichwort ist der [Rückfall auf default](SMUBot-v2.md) noch zu entscheiden. Private oder deaktivierte Listen dürfen über die Stichwortsuche nicht unberechtigt zugänglich werden.

**Externer Request ohne Twitch-Anbindung**

```json
{
  "selection": { "playlist_id": "6", "item_id": "25" },
  "requester": { "display_name": "Gast am Schlagzeug" },
  "priority": "none"
}
```

**Beispielantwort mit HTTP 201**

```json
{
  "data": {
    "session_id": "81",
    "entry_id": "301",
    "request_id": "97",
    "song": { "id": "44", "artist": "White Creek", "title": "Probe" },
    "requester": { "display_name": "Gast am Schlagzeug" },
    "state": "open",
    "priority": false,
    "position": 1,
    "requested_at": "2026-12-27T18:35:00Z"
  },
  "meta": { "event_id": "914" }
}
```

Bei bestätigtem Absender löst das Backend die stabile Twitch-ID innerhalb der Aktion zum Kanalkonto auf. Der Bot benötigt dafür keine Namenssuche und keinen separaten Aufruf zur Benutzeranlage. Fehlende oder ungültige Identitätsdaten führen zur Ablehnung. Freitext ist eine ausdrücklich gewählte Variante.

Bei `{"requester":{"account_id":"42"}}` muss die Zuordnung durch den authentifizierten Absender oder einen für die Zuordnung berechtigten Akteur belegt sein. Eine beliebige Konto-ID erteilt keine Erlaubnis, Guthaben zu verwenden. Der Chatbot verwendet `{"requester":{"self":true}}` mit bestätigtem Absender. Bei Freitext wird auch ein identischer Twitch-Name keinem Konto zugeordnet.

`POST E/prioritize` akzeptiert `{"source":"viewer"}` oder `{"source":"moderation"}`. Nur der bestätigte Requester darf seine eigenen Vorteile einsetzen. Bei `viewer` wählt das Backend zuerst die freie Sub-Prio, anschließend einen Punkt. Ein externer Dienst darf mit `queue.prioritize` ausschließlich die Moderationsvariante nutzen. Ein vom Bot übermittelter Moderator braucht für die Moderationsvariante ein bestätigtes Moderationsrecht. Bei abgeschalteter Prio sind beide Varianten gesperrt.

| Fehlercode | Bedeutung |
|---|---|
| `QUEUE_CLOSED` / `PRIORITY_REQUIRED` | Annahme gesperrt oder nur Prio erlaubt |
| `PRIORITY_DISABLED` / `PRIORITY_LIMIT_REACHED` | Kanal erlaubt keine neue Prio oder persönliches Sessionlimit erreicht |
| `REQUEST_LIMIT_REACHED` / `INSUFFICIENT_POINTS` | Zu viele offene Wünsche oder weder Gratisvorteil noch Punkt vorhanden |
| `SONG_ALREADY_OPEN` / `SONG_UNAVAILABLE` | Dublette, gesperrter oder inaktiver Song |
| `NO_ELIGIBLE_SONG` | Keine zulässige Auswahl aus Playlist oder Stichwort |
| 403 `REQUESTER_NOT_VERIFIED` | Persönliche Vorteile oder ein fremdes Konto ohne Berechtigung angefordert |

Bei Ablehnung bleiben Guthaben, Gratisvorteil, Statistik und Queue unverändert. Eine nachträgliche Prio verbraucht keinen zusätzlichen Request-Platz.

## 7. Songkatalog und Playlists

`P` steht für `C/playlists/{playlist_id}`. `Katalog` bedeutet Inhaber, Moderation, autorisierter Bot oder Dienst mit `channel.read`. Öffentliche Leser sehen die Songinformationen freigegebener Queues und öffentlich freigegebene Playlists. Die Sichtbarkeit des Kanals hat Vorrang. Inhaber und Moderation sehen auch private Playlists und inaktive Songs. Externe Dienste benötigen dafür neben `channel.read` das jeweilige Verwaltungsrecht `playlists.write` oder `songs.write`.

| Methode und Pfad | Zugriff | Eingabe | Erfolg | Ereignis / besonderer Fehler |
|---|---|---|---|---|
| `GET C/songs` | Katalog | `q?, video_id?, inactive?` | Songs[] | Inaktive nur für Katalogverwaltung |
| `GET C/songs/{song_id}` | Katalog | – | Song | 404 `SONG_NOT_FOUND` |
| `POST C/songs` | `songs.write` | `artist, title, url?, tags?` | 201 Song oder 200 bei bekannter Video-ID | `song.created` bei Neuanlage |
| `PATCH C/songs/{song_id}` | `songs.write` | Songfelder, `is_banned?, is_inactive?` | Song | `song.updated`, `VIDEO_ID_CONFLICT` |
| `DELETE C/songs/{song_id}` | `songs.write` | – | 204, referenzierte Songs deaktivieren | `song.removed` |
| `GET C/music/search` | Katalog | `q, first?` | Externe Treffer mit Titel, Interpret, URL und Dauer | 503 `PROVIDER_UNAVAILABLE` |
| `GET C/playlists` | Lesen | `keyword?, q?` | Sichtbare Playlists[] | Private Listen nur mit Verwaltungsrecht |
| `GET P` | Lesen | – | Sichtbare Playlist | 404 für verborgene Listen |
| `POST C/playlists` | `playlists.write` | `title, description?, visibility, keywords?, favorite?` | 201 manuelle Liste | `playlist.created` |
| `POST C/playlists/import` | `playlists.write` | `url, visibility, keywords?` | 201 importierte Liste | `playlist.created`, `PLAYLIST_EXISTS` |
| `PATCH P` | `playlists.write` | Titel, Beschreibung, Sichtbarkeit, Keywords oder Favoritenstatus | Playlist | `playlist.updated` |
| `DELETE P` | `playlists.write` | – | 204, historische Verweise erhalten | `playlist.removed` |
| `GET P/items` | Lesen | – | Sichtbare Einträge[] nach Position | 404 bei fehlender Freigabe |
| `POST P/items` | `playlists.write` | `song_id, position?` | 201 Listeneintrag | `playlist.updated` |
| `PATCH P/items/{item_id}` | `playlists.write` | `position` | Eintrag mit neuer Position | `playlist.updated`, 422 `INVALID_POSITION` |
| `DELETE P/items/{item_id}` | `playlists.write` | – | 204, Song bleibt erhalten | `playlist.updated` |

Suchergebnisse eines Anbieters sind Vorschläge. Erst die Annahme oder der explizite Import speichert lokale Daten. Deaktivierte Songs und Listen bleiben aus der aktiven Suche und Zufallsauswahl ausgeschlossen. Die API verknüpft identische Video-IDs nur innerhalb desselben Kanals.

## 8. Benutzer, Punkte und Ereignisse

| Methode und Pfad | Zugriff | Eingabe | Erfolg | Ereignis / besonderer Fehler |
|---|---|---|---|---|
| `GET C/users` | `users.read` | `q?` | Kanalkonten[] | Keine Freitextkonten |
| `GET C/users/{user_id}` | `users.read` | – | Kanalkonto und aktuelle Rollen | 404 `USER_NOT_FOUND` |
| `GET C/users/{user_id}/points` | `points.read` | – | Guthaben, Limit, Sessionverbrauch, Gratisvorteil | Bot auch mit `self` für eigenen Absender |
| `GET C/users/{user_id}/ledger` | `points.read` | `from?, to?` | Buchungen[] mit Grund und Referenz | – |
| `POST C/users/{user_id}/adjustments` | `points.adjust` | `delta, reason` | 201 Buchung mit neuem Saldo | `points.changed`, `INSUFFICIENT_POINTS` |
| `POST C/source-events` | `events.submit` oder Bot | `provider, external_id, type, twitch_id, quantity?, occurred_at` | 201 Ergebnis, 200 bei bekannter Meldung | `points.changed` bei Buchung, `SOURCE_EVENT_CONFLICT` |
| `GET C/events` | Lesen | `after?` oder `Last-Event-ID` | SSE gemäß Teil A | `reset_required` bei abgelaufener Lücke |
| `GET C/stats` | `stats.read` | `session_id?, from?, to?, group_by?, metric?` | Kennzahlen oder gruppierte Zeilen[] | 422 `INVALID_RANGE` |

`user_id` bezeichnet das Kanalkonto. `account_id` bezeichnet das globale SMUBot-Konto. Die externe `twitch_id` ist nur bei autorisierten Integrationen zulässig. Der Kanal ergibt sich immer aus dem Pfad. Einzahlungen über `adjustments` unterliegen der Obergrenze. Vollständige Erstattungen entstehen ausschließlich durch die zugehörige Queue-Aktion. Die API akzeptiert keine frei gesetzte Kontosumme.

**Beispiel für ein externes Ereignis** mit `POST C/source-events`

```json
{
  "provider": "twitch",
  "external_id": "evt-7782",
  "type": "gift_sub",
  "twitch_id": "123456",
  "quantity": 5,
  "occurred_at": "2026-12-27T18:38:00Z"
}
```

Das Backend prüft die für den Anbieter zugelassene Quelle. `follow` und `raid` zählen je Ereignis als eine Einheit, Follow höchstens einmal je Konto und Kanal. `gift_sub` und `bits` erfordern eine positive ganzzahlige Menge. Bei Satz 0,2 und freier Kapazität ergibt das Beispiel einen Punkt. Die Kombination aus Kanal, Anbieter und externer ID wird auch bei null Punkten gespeichert. Geänderter Inhalt unter bekannter ID ergibt einen Konflikt.

**Statistik.** `metric` trennt `requests` und `plays`, `group_by` erlaubt `song`, `user` oder `session`. Der Zeitraum beginnt inklusive `from` und endet exklusiv `to`. Unbekannte historische Spielzeiten werden separat ausgewiesen. Eine Übernahme ist kein neuer Wunsch. Ein Freitext-Requester zählt zum Song, aber zu keinem Twitch-Konto.

### Live-Daten

`GET C/state` liefert auch ohne aktive Session eine gültige Antwort. Beispiel nach Abschluss einer Session mit zuvor offener Annahme:

```json
{
  "data": {
    "channel_id": "17",
    "session": null,
    "queue_mode": "open",
    "accepting_requests": false,
    "queue": [],
    "next_entry_id": null,
    "event_id": "920"
  }
}
```

Die Verbindung startet anschließend über `GET C/events?after=920`. Die letzte verarbeitete ID ist kanalbezogen. Bei aktiver Session ohne Prio bleibt `next_entry_id` ebenfalls leer. Das Backend wählt keinen normalen Wunsch automatisch aus.

| Ereignisgruppe | Nutzdaten und Empfänger |
|---|---|
| `session.started`, `session.closed` | Session-ID, Zeitpunkt und öffentliche Zustandsänderung. Finanzielle Einzelheiten ausschließlich in privaten Antworten. |
| `queue.*`, `request.*` | Session-ID, betroffene Eintrags- und Request-ID soweit vorhanden, neuer Zustand oder Hinweis zum Neuabruf. Sichtbarkeit wie die Queue. |
| `song.*`, `playlist.*` | Objekt-ID und Änderung für berechtigte Katalogzugriffe. Änderungen an sichtbaren Queue-Daten lösen zusätzlich `queue.updated` aus. |
| `points.changed` | Kanalkonto, Buchungs-ID, Delta und Guthaben ausschließlich mit `points.read`. Auch bei Abbuchungen und Erstattungen. |
| `channel.created`, `settings.updated`, `rewards.updated`, `key.*` | Nur Inhaber. Keine Geheimnisse. Öffentliche Modusänderungen separat als `queue.mode_changed` melden. |

## 9. Durchgängiger Abnahmelauf

1. Ein Inhaber meldet sich an und registriert einen Kanal. Die Antwort enthält drei feste Anbindungen und `unlisted`. Der Kanal fehlt im öffentlichen Verzeichnis und ist per Direktlink erreichbar.
2. Der Inhaber erstellt einen Schlüssel mit `channel.read` und `queue.play`. Ein Moderator kann weder diesen Schlüssel ändern noch einen zentralen Zugang entfernen.
3. Der Moderator startet eine Session und öffnet die Annahme. Ein Zuschauer stellt über den Bot einen Wunsch. Die API liefert eine Request-ID und eine Eintrags-ID.
4. Die Moderation priorisiert den Eintrag. Der externe Schlüssel markiert ihn als gespielt. Eine identische Wiederholung liefert dieselbe Wiedergabe. Die Statistik zählt einen Wunsch und eine Wiedergabe.
5. Der Inhaber stellt auf `private` um. Die anonyme Live-Verbindung endet. Der externe Schlüssel kann noch lesen, bis der Inhaber ihn widerruft. Bot und Panels bleiben angebunden.
6. Die Moderation schließt die Session ab. Die Queue ist archiviert. Ein erneuter Start übernimmt die gewählten normalen Wünsche, die Einstellungen und das Guthaben nach Erstattungen.

## 10. Abnahme der Berechtigungen

Die folgenden Beispiele setzen eine aktive Session, einen offenen normalen Wunsch und gültige Anmeldedaten voraus. Bezeichnungen wie `C` und `E` sind in Abschnitt 1 definiert.

### B1 – Moderation

| Aufruf durch einen Moderator | Erwartetes Ergebnis |
|---|---|
| `PATCH C/songs/44` mit `{"is_banned":true}` | 200, Song im eigenen Kanal gesperrt |
| `POST C/playlists` mit `{"title":"Zugaben","visibility":"private"}` | 201, Playlist angelegt |
| `POST C/users/28/adjustments` mit `{"delta":2,"reason":"Korrektur einer Fehlbuchung"}` | Bei genügend Platz unter dem Limit 201, genau eine Buchung mit Moderator als Akteur |
| `GET C/users/28/ledger` | 200, Korrektur samt Grund sichtbar |
| `PUT S/queue/mode` mit `{"mode":"closed"}` | 200, Annahme geschlossen, Session bleibt aktiv |
| `GET C/integrations`, `GET C/keys`, `GET C/deletion-preview` | Jeweils 403, keine Verwaltungsdaten |
| `PATCH C/settings`, `PATCH C/rewards`, `DELETE C` | Jeweils 403, unveränderter Kanal |

Die API prüft diese Rechte pro Kanal. Ein Moderator bei Kanal A kann zugleich Inhaber von Kanal B sein. Die Rechte für B gelten nie automatisch für A. Das öffentliche Betrachten einer Queue verleiht keinen Zugriff auf die Overlay-Verwaltung.

### B2 – Sichtbarkeit und Overlays

| Aufruf | `public` | `unlisted` | `private` |
|---|---|---|---|
| Kanal in `GET /channels` | Enthalten | Ausgelassen | Ausgelassen |
| Anonymes `GET C/state` über Direktlink | 200 | 200 | 404 |
| Anonymes `GET C/events` über Direktlink | SSE | SSE | 404 |
| `GET C/state` als bestätigter Moderator | 200 | 200 | 200 |

Der Wechsel zu `private` unterbindet auch die Nachlieferung über alte Ereignis-IDs. Es gibt keinen gesonderten Overlay-Endpunkt und keine Ausnahme für OBS.

### B3 – Kostenlose Prio durch ein externes Tool

Ein Dienst mit `queue.prioritize` kann einen bekannten offenen Eintrag priorisieren. Die Dienstidentität ergibt sich ausschließlich aus dem Schlüssel. Der Requester bleibt unverändert.

```http
POST /api/v2/channels/17/sessions/81/queue/301/prioritize HTTP/1.1
Host: api.example.org
Authorization: Bearer <SMUBot-Schlüssel>
Idempotency-Key: 2b8ea501-71af-48a8-88b6-dda049725375
Content-Type: application/json

{"source":"moderation"}
```

| Ausgangslage | Ergebnis |
|---|---|
| Kein Guthaben, Gratis-Prio verbraucht oder persönliches Kontingent ausgeschöpft | 200, Prio aktiv, keine Änderung an Guthaben oder Vorteilen |
| Freitext-Requester ohne Twitch-Konto | 200, Prio aktiv, kein Benutzerkonto angelegt |
| Erneute Zustellung mit identischem Vorgangsschlüssel | Ursprüngliches Ergebnis, keine zweite Vergabe |
| `allow_priority=false` | 409 `PRIORITY_DISABLED` |
| Fehlendes `queue.prioritize` oder fremder Benutzer als angeblicher Absender | 403, keine Änderung |
| Externer Dienst fordert `{"source":"viewer"}` an | 403 `REQUESTER_NOT_VERIFIED`, auch mit `points.adjust` |
| Externer Dienst versucht mit `queue.prioritize` allein eine Punktekorrektur | 403, keine Buchung |

Eine erfolgreiche Moderations-Prio erzeugt `request.prioritized`. Ohne Kontobewegung entsteht kein `points.changed`. Das persönliche Limit und die kostenlose Sub-Prio bleiben auch nach der Wiedergabe unberührt.

**Berechtigungsprüfung.** Bei einem neuen Request mit `priority: moderation` benötigt ein Dienst sowohl `requests.create` als auch `queue.prioritize`. Für einen bestehenden Wunsch genügt `queue.prioritize`. Für die Rückstufung ist `queue.demote` erforderlich. Eine kostenlose Prio wird beim Entfernen, Zurückstufen oder Sessionabschluss niemals als Guthaben erstattet.

