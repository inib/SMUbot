# SMUBot 2.0 – API-Spezifikation, Teil A

**Grundkonzept · Entwurf 0.4 · 27.12.2026**

Grundlage sind [Pflichtenheft 0.9](Pflichtenheft-Backend.md) und [Datenbankmodell 0.5](Datenbankmodell-Backend.md). Dieses Dokument schlägt gemeinsame Regeln für alle Endpunkte vor. Die Beispiele zeigen den geplanten Vertrag. [Teil B](API-Endpunktkatalog.md) beschreibt die einzelnen Operationen.

## 1. Wie ein Tool startet

Ein Tool braucht die API-Adresse und gegebenenfalls einen Zugang. Im Beispiel ist die konfigurierte Adresse `https://api.example.org/api`. Das Tool ruft genau diese Adresse per GET ab. Alle weiteren Links werden relativ zur Antwort-URL aufgelöst. So funktionieren auch Installationen unter einem zusätzlichen Pfad.

```json
{
  "data": {
    "ready": true,
    "versions": ["v2"],
    "auth_methods": ["twitch", "service_key"],
    "links": {
      "api": "./api/v2/",
      "login": "./api/v2/auth/login",
      "me": "./api/v2/me",
      "channels": "./api/v2/channels",
      "openapi": "./api/v2/openapi.json"
    }
  }
}
```

Der Einstieg bleibt öffentlich und versioniert die verfügbaren Verträge. Die kanonische Einstiegsadresse endet auf `/api` ohne abschließenden Schrägstrich. Bei `ready=false` bleiben Status und geschützte Einrichtung erreichbar. Fachaufrufe antworten mit `503 SETUP_REQUIRED`.

| Tool | Ablauf ab dem Einstieg |
|---|---|
| Öffentliches Overlay | Kanal aus dem öffentlichen Verzeichnis oder einer kanalbezogenen URL wählen. Zustand laden, dann Ereignisse abonnieren. |
| Queueverwaltung | Twitch-Anmeldung starten, über `me` erlaubte Kanäle und Aktionen laden, bei mehreren Kanälen auswählen. |
| Streamer.bot oder lokaler Dienst | Dienstschlüssel im Header senden. `me` liefert den zugehörigen Kanal und die erlaubten Aktionen. Eigene Twitch-Zugangsdaten entfallen. |
| Betreiberverwaltung | Separat geschützten Verwaltungszugang verwenden. Die Einrichtung muss vor der ersten Twitch-Anbindung funktionieren. |

Eine **Session** bezeichnet immer die fachliche Queue-Session. Die **Anmeldesitzung** regelt ausschließlich den Zugriff. An- oder Abmeldung verändert keine Queue.

## 2. Wer darf was?

Das Backend prüft für jeden Aufruf den Akteur, den Zielkanal, die betroffenen Ressourcen und die konkrete Aktion. Ein aktiver Kanal wird nicht global in der Anmeldung gespeichert. Zwei geöffnete Fenster können verschiedene Kanäle bedienen.

| Zugriff | Öffentliche Daten | Queue, Sessions, Katalog und Punktekonten bedienen | Kanalregeln und Schlüssel verwalten | System einrichten |
|---|---|---|---|---|
| Ohne Anmeldung | Ja | Nein | Nein | Nein |
| Twitch-Moderator im Zielkanal | Ja | Ja | Nein | Nein |
| Twitch-Inhaber des Zielkanals | Ja | Ja | Ja | Nein |
| Dienstschlüssel | Ja | Nur freigegebene Aktionen im gebundenen Kanal | Nein | Nein |
| Betreiberzugang | Ja | Keine automatische Freigabe | Keine automatische Freigabe | Ja |

Inhaber und Moderation dürfen gleichermaßen Songs und Playlists pflegen und persönliche Punkte mit Begründung korrigieren. Nur Inhaber verwalten Kanalregeln, automatische Vergabesätze, Sichtbarkeit, Overlay-Konfiguration, Dienstzugänge und Kanallöschung. Externe Dienste mit `queue.prioritize` vergeben ausschließlich kostenlose Moderations-Prios. Eine manuelle Kontokorrektur erfordert das eigenständige Recht `points.adjust`.

Die spätere Selbstverwaltung eigener Requests ist reserviert. VIP und Sub verleihen keine Verwaltungsrechte. Die Antwort von `GET /api/v2/me` zeigt beispielsweise einen Inhaber, der andernorts moderiert. Die Aktionsliste ist hier gekürzt.

```json
{
  "data": {
    "actor": { "type": "user", "id": "42" },
    "channels": [
      { "id": "17", "name": "Kanal A", "actions": ["queue.play", "sessions.close", "songs.write", "playlists.write", "points.adjust", "settings.write"] },
      { "id": "23", "name": "Kanal B", "actions": ["queue.play", "sessions.close", "songs.write", "playlists.write", "points.adjust"] }
    ]
  }
}
```

Eine erfolgreiche Twitch-Anmeldung erzeugt keinen Kanal. Eine Namensänderung ändert weder die Twitch-ID noch bestehende Zuordnungen. Die Aktionsliste hilft Tools bei der Bedienung. Für die spätere Ausführung zählt die aktuelle Berechtigung. Twitch liefert die Rollen. SMUBot übersetzt diese je Kanal in Aktionen. Ein Dienst erhält seine erlaubten Aktionen direkt über seinen Schlüssel.

### Feste Anbindungen und Sichtbarkeit

Bei Kanalregistrierung richtet das Backend die zentralen Anbindungen für Chatbot, Queue-Panel und Betreiber-Panel gemeinsam ein. Ihre Aktionsprofile sind fest. Die Kanalverwaltung kann sie nur einsehen. Die frei konfigurierbaren Dienstschlüssel in der Tabelle gelten ausschließlich für zusätzliche Tools.

Der zentrale Bot authentifiziert sich serverseitig und erhält seine Kanäle über die API. Die bereitgestellten Panels arbeiten im Kontext der angemeldeten Person bzw. des separat geschützten Betreibers. Ihre feste Anbindung ersetzt keine persönliche Rechteprüfung. Eine vom Browser übermittelte App-Kennung verleiht keine Rechte.

Nur `public` erscheint im Verzeichnis. `unlisted` ist der Standard und per Direktlink lesbar. Wer den Link kennt, kann ihn weitergeben. `private` erfordert auch bei bekannten IDs eine Berechtigung. Diese Prüfung umfasst Unterressourcen, Statistiken, Archive, Ereignisse und Nachlieferung. Bei Verschärfung der Sichtbarkeit beendet das Backend unberechtigte Verbindungen. Zentrale Anbindungen bleiben bestehen. Die SMUBot-Overlays verwenden ausschließlich anonyme Lesezugriffe. Für `private` gibt es weder Overlay-Zugriff noch besondere Overlay-Schlüssel.

### Anmeldung und Widerruf

- **Personen.** Das Backend startet den Twitch Authorization Code Flow mit einmaligem, an den Browser gebundenem `state` und registrierter Rücksprungadresse. Es tauscht den Code serverseitig ein und prüft Konto, App und Scopes. Twitch-Zugangsdaten verbleiben im Backend. Der Browser erhält eine widerrufbare Anmeldesitzung per Cookie mit `Secure`, `HttpOnly` und `SameSite=Lax`.
- **Gültigkeit.** Das Backend validiert verwendete Twitch-Tokens beim Start und danach stündlich. Es prüft neue Scope-Anforderungen beim Zugriff. Fehlen der angemeldeten Person benötigte Scopes, endet ihre Anmeldung mit `401 REAUTH_REQUIRED` und einem Login-Link. Fehlt die Freigabe des Kanalinhabers, erhält ein Moderator `409 CHANNEL_REAUTH_REQUIRED`. Er kann die Freigabe des Inhabers nicht selbst erneuern.
- **Rollen.** Vor privilegierten Aktionen veraltete Rollen bei Twitch aktualisieren. Bei bestätigtem Rechteverlust Zugriff verweigern. Bei vorübergehend nicht prüfbarer Berechtigung `503 ROLE_CHECK_UNAVAILABLE` liefern und keine Änderung buchen. Ein Twitch-Ausfall beendet keine Session.
- **Dienste.** Pro Tool und Kanal einen eigenen Schlüssel ausstellen, einmal anzeigen, als Hash speichern und einzeln widerrufen. Übertragung ausschließlich per HTTPS im Header `Authorization: Bearer <SMUBot-Schlüssel>`. Keine Schlüssel in URLs, Logs oder öffentlich ausgeliefertem JavaScript. Ein Twitch-Token ist kein SMUBot-Schlüssel.
- **Betreiber.** Der Webserver schützt die Verwaltungsoberfläche und die Verwaltungsrouten unter `/api/v2/admin/`. Direkter Zugriff unter Umgehung dieses Schutzes muss ausgeschlossen sein. Die öffentliche API akzeptiert keine vom Client behauptete Betreiberrolle.
- **Browser.** Bevorzugt gemeinsame Herkunft oder HTTPS-Subdomains derselben Site. Bei getrennten Ursprüngen erlaubt CORS nur konfigurierte Browser-Ursprünge für Anfragen mit Cookies. Für schreibende Browseraufrufe mit automatisch mitgesendeten Anmeldedaten verlangt das Backend einen gültigen CSRF-Token und prüft den Ursprung. Das gilt auch für die Betreiberverwaltung. Der Anmeldekontext liefert den CSRF-Token separat vom HttpOnly-Cookie.

## 3. Gemeinsame HTTP-Regeln

| Thema | Vereinbarung |
|---|---|
| Version | Fachrouten beginnen mit `/api/v2/`. Es gibt keine Alt-API-Adapter. Neue optionale Felder dürfen hinzukommen. Inkompatible Änderungen erhalten eine neue Hauptversion. |
| Pfade | Englische Ressourcennamen im Plural, Kanal als feste ID im Pfad. Beispiel `/api/v2/channels/17/sessions`. Anzeigenamen dienen der Suche. |
| Methoden | GET liest. POST erzeugt Ressourcen oder löst Aktionen aus. PUT ersetzt den vollständigen Zustand einer Ressource. PATCH ändert genannte Felder. DELETE entfernt gemäß Fachregel, bei historischen Katalogverweisen durch Deaktivierung. |
| Format | UTF-8 und `application/json`. IDs als undurchsichtige Zeichenketten, Zeitpunkte in UTC nach RFC 3339, etwa `2026-12-27T18:30:00Z`. Guthaben als Ganzzahl, dezimale Vergabesätze als Zeichenkette wie `"0.2"`. |
| Antworten | `200` mit `data` für Ergebnisse, `201` mit `Location` für neue Ressourcen, `204` ohne Inhalt. Leere Listen enthalten `data: []`. Fehlende optionale Werte können laut Schema `null` sein. |
| Validierung | Unbekannte Eingabefelder ablehnen, unbekannte optionale Antwortfelder ignorieren. Bei PATCH bleibt ein ausgelassenes Feld unverändert. `null` löscht nur ausdrücklich optionale Werte. |
| Vertraulichkeit | Öffentliche Antworten verwenden eigene Feldlisten. Keine internen Twitch-IDs, Rollen, Guthaben, Schlüssel oder Prio-Zahlungsquellen. Personalisierte Antworten und Live-Zustände erhalten `Cache-Control: no-store`. |
| Dokumentation | OpenAPI 3.1 beschreibt Formate, Zugänge, Beispiele und Fehler. Die Ereignistypen erhalten eigene JSON-Schemata. |

**Blättern wie bei Twitch.** Für Archive, Songs und Listen gelten `first` (Standard 20, maximal 100) und `after`. Der Cursor ist eine unverändert zurückzusendende Seitenmarke, gebunden an Kanal, Filter und Sortierung. Ein leeres `pagination` beendet die Liste. Sessions werden nach Startzeit und ID absteigend sortiert. Die aktuelle Queue wird als zusammenhängender Zustand geladen.

```json
{
  "data": [{ "id": "81", "started_at": "2026-12-27T18:30:00Z" }],
  "pagination": { "cursor": "c_8px4" }
}
```

## 4. Sichere Wiederholung und gleichzeitige Bedienung

**Ein Klick entspricht einer Vorgangs-ID.** Für fachliche Schreibaktionen sendet das Tool einen selbst erzeugten, eindeutigen `Idempotency-Key`, etwa eine UUID. Dies ist eine SMUBot-Konvention. Bei einem Timeout verwendet es denselben Schlüssel und dieselben Daten. Eine bewusst neue Aktion erhält einen neuen Schlüssel.

```http
POST /api/v2/channels/17/sessions/81/queue/top/played HTTP/1.1
Host: api.example.org
Authorization: Bearer <SMUBot-Schlüssel>
Idempotency-Key: 64114f86-34b3-4f2e-ad18-a0d20234967c
Content-Type: application/json

{"expected_entry_id":"301"}
```

```json
{
  "data": { "session_id": "81", "entry_id": "301", "request_id": "97", "state": "played" },
  "meta": { "event_id": "915" }
}
```

1. Das Backend prüft die aktuelle Berechtigung. Dann sucht es den Vorgang anhand von Kanal, Akteur und Schlüssel. Bei Diensten bezeichnet der Akteur den konkreten Schlüssel, bei Personen das Konto.
2. Ist der Vorgang erfolgreich gespeichert, liefert eine identische Wiederholung das gespeicherte Ergebnis. Geänderte Methode, Ziel, Eingaben oder Vorbedingungen ergeben `409 IDEMPOTENCY_CONFLICT`.
3. Erst bei einem neuen Vorgang löst das Backend `top` auf. Stimmen aktive Session oder erwarteter Eintrag nicht mehr, folgt `409 SESSION_CHANGED` oder `409 QUEUE_CHANGED`. Eine verspätete Aktion darf keinen anderen Song treffen. Wo möglich, verwenden Tools direkt die Eintrags-ID.
4. Geschäftsänderung, Punkte, Ergebnis und Ereignisse werden gemeinsam gespeichert. Nach einem Verbindungsabbruch kann der Aufruf daher gefahrlos wiederholt werden. Die Vorgangs-ID bleibt unabhängig vom 24-Stunden-Fenster der Live-Ereignisse erhalten.

**Gleichzeitige Änderungen.** Für Kanaleinstellungen liefert GET einen starken `ETag`. PATCH sendet diesen in `If-Match`. Ein fehlender Wert ergibt `428`, ein veralteter `412`. Das Tool lädt dann neu und lässt die Änderung erneut prüfen. Eine bereits gespeicherte identische Wiederholung wird vor dem erneuten Versionsvergleich erkannt.

**Externe Ereignisse.** Eine Twitch-Meldung behält zusätzlich ihre originale Nachrichten-ID. Doppelte Zustellungen derselben Meldung dürfen auch bei unterschiedlichen Vorgangs-IDs nur einmal Punkte vergeben. Pro Ereignistyp wird eine maßgebliche Eingangsquelle festgelegt. Eine Freitextangabe zum Requester reicht für die Anzeige, aber niemals zum Belasten eines Twitch-Kontos.

## 5. Fehler und Begrenzungen

Fehler folgen RFC 9457 mit `Content-Type: application/problem+json`. Für Programme ist `code` stabil. Für Menschen beschreibt `detail` den konkreten Fall. `request_id` bleibt dem Songwunsch vorbehalten. `trace_id` identifiziert den technischen Aufruf im Betriebslog.

```json
{
  "type": "https://api.example.org/api/v2/problems/queue-closed",
  "title": "Annahme geschlossen",
  "status": 409,
  "code": "QUEUE_CLOSED",
  "detail": "Die Session ist aktiv und nimmt derzeit keine neuen Wünsche an.",
  "trace_id": "t_a83c19"
}
```

| HTTP | Beispiel | Reaktion des Tools |
|---|---|---|
| 400 / 422 | `INVALID_JSON` / `INVALID_FIELD` | Syntax oder benanntes Eingabefeld korrigieren. |
| 401 / 403 | `REAUTH_REQUIRED` / `ACTION_FORBIDDEN` | Erneut anmelden oder fehlende Berechtigung anzeigen. |
| 404 | `ENTRY_NOT_FOUND` | Ziel im gewählten Kanal prüfen. Keine Auskunft über private Objekte anderer Kanäle. |
| 409 | `QUEUE_CHANGED`, `PRIORITY_LIMIT_REACHED` | Zustand aktualisieren und fachliche Ursache anzeigen. Keine blinde Wiederholung. |
| 412 / 428 | `VERSION_MISMATCH` / `PRECONDITION_REQUIRED` | Aktuelle Version laden. |
| 429 / 503 | `RATE_LIMITED` / `SERVICE_UNAVAILABLE` | `Retry-After` in Sekunden beachten. Bei vorübergehenden Fehlern begrenzt mit wachsendem Abstand wiederholen. |
| 500 | `INTERNAL_ERROR` | Technische Referenz anzeigen. Bei unklarem Ausgang denselben Vorgangsschlüssel behalten. |

Das Backend begrenzt Aufrufe je Dienstschlüssel, Konto oder anonymem Ursprung. Die genauen Grenzwerte sind Betriebsparameter. Twitch-Limits behandelt das Backend zentral. Tools müssen keine eigenen Twitch-Abfragen als Ersatz starten.

## 6. Live-Zustand und Wiederverbindung

Die API liefert den aktuellen Zustand und die letzte Ereignis-ID desselben Kanals aus einer gemeinsamen Lesetransaktion. Die ID ist eine fortlaufende Zahl je Kanal und wird im JSON als Zeichenkette übertragen. Der nächste Abruf beginnt **nach** dieser ID.

```mermaid
sequenceDiagram
    participant T as Tool
    participant A as API
    T->>A: GET /channels/17/state
    A-->>T: Queue und event_id 914
    T->>A: GET /channels/17/events?after=914
    A-->>T: 915 request.played
    Note over T,A: Verbindung unterbrochen
    T->>A: Last-Event-ID 915
    alt Verlauf verfügbar
        A-->>T: Fehlende und danach neue Ereignisse
    else Verlauf abgelaufen
        A-->>T: reset_required
        T->>A: Zustand erneut laden
    end
```

Die Pfade im Diagramm sind relativ zu `/api/v2`. Eine Meldung über Server-Sent Events (SSE) mit `Content-Type: text/event-stream` sieht so aus. Eine Leerzeile beendet die Meldung.

```text
id: 915
event: request.played
data: {"channel_id":"17","session_id":"81","entry_id":"301","request_id":"97","played_at":"2026-12-27T18:42:00Z"}

```

- Beim ersten Verbinden verwendet das Tool `after`. Bei automatischer Wiederverbindung hat `Last-Event-ID` Vorrang. Der Server schließt die Lücke zwischen Nachlieferung und Live-Betrieb. Doppelte Ereignisse werden anhand von Kanal und ID erkannt.
- Ist der benötigte Verlauf nach 24 Stunden nicht mehr verfügbar, sendet der Server `reset_required` ohne Ereignis-ID. Das Tool schließt die Verbindung, lädt den Zustand neu und startet mit dessen ID. So kann auch ein Browser ohne Zugriff auf HTTP-Fehlerdetails reagieren.
- Der Server prüft die Sichtbarkeit bei Nachlieferung und Live-Zustellung. Ausgefilterte private Ereignisse können Nummern überspringen. Nur der Server entscheidet, ob ein Neuabruf nötig ist. Bei Kanal-, Konto- oder Rechtewechsel lädt das Tool den Zustand neu. Widerruf beendet betroffene geschützte Verbindungen.
- Browser verwenden für öffentliche Daten oder Cookie-Zugriff `EventSource`. Dienste mit Bearer-Header verwenden einen HTTP-Client mit SSE-Unterstützung. Ein Browser mit erforderlichem eigenem Header kann `fetch` mit lesbarem Antwortstrom verwenden. Zugangsdaten gehören nie in den Verbindungslink.
- Eine Anzeige kann nach einem Ereignis den Zustand neu laden. Automationen reagieren auf konkrete Ereignistypen. Eine wiederholbare Folgeaktion verwendet einen aus Kanal, Ereignis-ID und Aktion abgeleiteten Vorgangsschlüssel.

## 7. Abnahme und Übergang zu Teil B

1. Ein Tool findet mit der Basis-URL die API und erhält mit einem Dienstschlüssel genau seinen Kanal. Ein Moderator kann eine Queue bedienen, aber keine Kanalregeln ändern.
2. Eine neue Scope-Anforderung löst die erneute Anmeldung der zuständigen Person aus. Session, Queue und Guthaben bleiben unverändert.
3. Zwei Moderatoren sehen denselben ersten Song. Der erste hakt ihn ab. Der zweite erhält einen Konflikt. Eine Wiederholung des ersten Aufrufs liefert dessen ursprüngliches Ergebnis.
4. Zwischen Zustandsabruf und Ereignisverbindung wird ein Request angelegt. Das Tool erhält ihn beim Verbindungsaufbau. Nach einer abgelaufenen Lücke kann es sich vollständig neu synchronisieren.
5. Eine öffentliche Verbindung erhält weder private Buchungen noch deren Inhalte bei der Nachlieferung. Eine doppelte Twitch-Meldung führt nur zu einer Gutschrift.

[Teil B](API-Endpunktkatalog.md) beschreibt die Operationen und den Abnahmelauf von der Anmeldung bis zum Sessionabschluss. Die dort festgelegten Ausnahmen für einmalige Geheimnisse und die Kanallöschung haben Vorrang vor der allgemeinen Wiederholungsregel.

## Referenzen

- [Twitch API Concepts](https://dev.twitch.tv/docs/api/guide/) zu Cursor und Seitenformat, [Twitch OAuth](https://dev.twitch.tv/docs/authentication/getting-tokens-oauth/) und [Tokenprüfung](https://dev.twitch.tv/docs/authentication/validate-tokens/).
- [Twitch EventSub](https://dev.twitch.tv/docs/eventsub/) zu mehrfacher Zustellung mit identischer Nachrichten-ID.
- [RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html) zu HTTP und bedingten Zugriffen, [RFC 6585](https://www.rfc-editor.org/rfc/rfc6585.html) zu 428 und 429, [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457.html) zum Fehlerformat.
- [RFC 9700](https://www.rfc-editor.org/rfc/rfc9700.html) zu OAuth und [OWASP CSRF Prevention](https://cheatsheetseries.owasp.org/cheatsheets/Cross-Site_Request_Forgery_Prevention_Cheat_Sheet.html) zum Schutz von Browseraktionen.
- [WHATWG Server-Sent Events](https://html.spec.whatwg.org/multipage/server-sent-events.html) und [OpenAPI 3.1](https://spec.openapis.org/oas/v3.1.0.html).

