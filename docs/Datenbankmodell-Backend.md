# SMUBot 2.0 – Datenbankmodell

**Entwurf 0.5 · 27.12.2026 · Grundlage ist das [Pflichtenheft 0.9](Pflichtenheft-Backend.md).**

Dieses Dokument beschreibt das vorgeschlagene relationale Modell für SQLite. Die Tabellen sind nach Verantwortung gruppiert. Die Implementierung und die Migration der Bestandsdaten folgen separat.

## 1. Vom Wunsch zur Wiedergabe

Ein **Song** ist ein Katalogeintrag. Ein **Request** hält fest, wer diesen Song wann angefragt hat. Ein **Queue-Eintrag** beschreibt, was mit diesem Wunsch in einer bestimmten Session passiert ist.

Beispiel für einen übernommenen Wunsch mit Request-ID 81

| Session | Queue-Eintrag | Ergebnis | Neue Wünsche | Wiedergaben |
|---|---|---|---:|---:|
| 12 | 301 | Normaler Wunsch zur Übernahme vorgemerkt | 1 | 0 |
| 13 | 328 | Durch die Moderation priorisiert und gespielt | 0 | 1 |

Beide Einträge verweisen auf Request 81. Das Archiv der Session 12 zeigt weiterhin den normalen Wunsch. Eine Korrektur der Wiedergabe in Session 13 berührt Session 12 nicht.

```mermaid
erDiagram
    channels ||--o{ sessions : umfasst
    channels ||--o{ songs : katalogisiert
    channels ||--o{ channel_users : kennt
    twitch_accounts ||--o{ channel_users : identifiziert
    channel_users o|--o{ requests : stellt
    songs ||--o{ requests : betrifft
    requests ||--|{ queue_entries : erscheint
    sessions ||--o{ queue_entries : enthaelt
    queue_entries ||--o{ playbacks : dokumentiert
    queue_entries ||--o{ priority_grants : erhaelt
    priority_grants o|--o{ point_entries : begruendet
    channel_users ||--o{ point_entries : besitzt
```

### Gemeinsame Regeln

- Eigene Datensätze haben eine ganzzahlige Primärschlüsselspalte `id`, sofern kein anderer Schlüssel angegeben ist. Twitch- und Video-IDs sind Text. Zeitpunkte werden einheitlich als UTC mit Millisekunden gespeichert. Bei Gleichstand entscheidet die ID.
- Alle kanalbezogenen Tabellen enthalten `channel_id`. Ihre Fremdschlüssel prüfen Kanal und Ziel gemeinsam, etwa `(channel_id, song_id) → songs(channel_id, id)`. Dafür hat das Ziel einen entsprechenden eindeutigen Schlüssel. SQLite aktiviert Fremdschlüssel auf jeder Verbindung.
- In den folgenden Tabellen kennzeichnet `?` ein optionales Feld. Aufzählungen werden per `CHECK` begrenzt. Boolesche Werte sind 0 oder 1. Alle übrigen Felder sind Pflicht, soweit keine Ausnahme für Altdaten genannt ist.

## 2. Konten, Kanäle und Zugang · A1–A4

| Tabelle | Wesentliche Felder und Regeln |
|---|---|
| `twitch_accounts` | Global. `twitch_id` eindeutig, `login`, `display_name`, `updated_at`. Namenswechsel ändern die Identität nicht. |
| `channels` | `owner_account_id` eindeutig und Verweis auf das Twitch-Konto des Inhabers, `created_at`, `last_event_seq` ab 0. |
| `channel_users` | `account_id`, `first_seen_at`. Eindeutig je Kanal und Konto. Bezug für Guthaben und persönliche Statistik, auch ohne eigene Anmeldung. |
| `twitch_role_cache` | Schlüssel ist `channel_user_id`. `is_mod`, `is_vip`, `is_sub`, `checked_at`, `valid_until`. Nur durch Twitch aktualisierbar. Fehlende oder veraltete Daten vor privilegierten Aktionen neu prüfen. |
| `oauth_grants` | Global. `account_id`, `purpose`, `scopes`, `credential_ref`, `expires_at`, `revoked_at?`. Getrennte Freigaben für Anmeldung, Kanalanbindung und Dienstkonto. |
| `login_sessions` | Global. `grant_id`, eindeutiger `token_hash`, `expires_at`, `revoked_at?`. Logout oder fehlende Scopes beenden nur die betroffene Anmeldung. |
| `central_apps` | Global. Stabiler eindeutiger `app_code` für `chatbot`, `queue_panel` und `admin_panel`. Feste Aktionsprofile gehören zur Backend-Version. Keine veränderbaren Rechte in den Kanaleinstellungen. |
| `channel_apps` | Primärschlüssel aus `channel_id` und `app_code`. Automatisch angelegte Zuordnung ohne Änderungs- oder Deaktivierungsflag. |
| `service_keys` | Nur externe Tools. `label`, eindeutiger `key_hash`, `permissions`, `created_at`, `revoked_at?`. Ein Schlüssel gilt für genau einen Kanal. |

Die Betreiberverwaltung wird separat abgesichert. Der Zugang setzt keinen Twitch-Datensatz voraus. Globale Betriebsparameter liegen in `system_settings(key, value)`. Geheimnisse werden über geschützte Referenzen eingebunden. `service_status` hält je Kanal und Dienst den letzten Status, Zeitstempel und optionalen Fehler. Betriebslogs bleiben getrennt von Queue-Ereignissen.

**Löschen.** Vor der bestätigten Kanallöschung ermittelt die API die betroffenen Daten. Die Löschung entfernt kanalgebundene Datensätze einschließlich Archive, Guthaben und Schlüssel in einer Transaktion. Konten und Anmeldungen, die in anderen Kanälen verwendet werden, bleiben erhalten. Normale Katalogänderungen dürfen keine historischen Requests löschen.

**Registrierung.** Kanal, Einstellungen, Vergaberegeln und alle zentralen Zuordnungen entstehen in einer Transaktion. Ein Fehler verwirft die Registrierung. Bei der Migration werden fehlende Zuordnungen für Bestandskanäle ergänzt. Das Backend prüft die Vollständigkeit beim Start. Der Betreiber kann zentrale Dienstzugangsdaten austauschen, ohne die Zuordnungen zu verändern. Browser erhalten keine zentralen Dienstgeheimnisse.

## 3. Einstellungen und Sessions · S1–S3, Q3–Q4

| Tabelle | Wesentliche Felder und Regeln |
|---|---|
| `channel_settings` | Primärschlüssel `channel_id`. `visibility` aus `public / unlisted / private` mit Standard `unlisted`, `queue_mode` aus `open / closed / priority_only`, `allow_priority`, `max_open_requests?`, `max_priority_per_session` mit Standard 3, `point_cap?`. Limits gelten je Benutzer. Null als Zahl sperrt, SQL-NULL bedeutet unbegrenzt. |
| `reward_rules` | Schlüssel aus Kanal und `event_type` für Follow, Raid, Bits und Gift Subs. `threshold`, `rate_numerator`, `rate_denominator`, `updated_at`. Schwelle und Nenner positiv, Zähler nicht negativ. |
| `sessions` | `started_at`, `ended_at?`, `close_policy?` aus `archive_all / carry_normal`, `started_by`, `closed_by?`. Ende und Abschlussentscheidung werden gemeinsam gesetzt. Ende frühestens zum Startzeitpunkt. |

Die Einstellungen existieren einmal je Kanal. Der manuelle Start erzeugt nur eine neue Session und gegebenenfalls übernommene Einträge. Es gibt keinen täglichen Reset. Ohne aktive Session ist die Annahme auch bei gespeichertem `open` gesperrt. `priority_only` erfordert `allow_priority = 1`.

## 4. Songs und Playlists · Q2, Q7, D1, D2

**D1 – Kanalbezug.** Jeder Kanal besitzt eigene Song- und Playlist-Datensätze. Der eindeutige Schlüssel für Videos ist `(channel_id, video_id)`. Suche, Import und Dublettenprüfung arbeiten ausschließlich im Zielkanal. Auch bei derselben Video-ID bleiben Metadaten, Sperren, Tags und Auswertungen unabhängig.

| Tabelle | Wesentliche Felder und Regeln |
|---|---|
| `songs` | `artist`, `title`, `video_id?`, `url?`, `tags?`, `is_banned`, `is_inactive`. Vorhandene Video-ID je Kanal eindeutig. Titel und Interpret allein erzwingen keine Zusammenführung. |
| `playlists` | `title`, `description?`, `source`, `external_id?`, `url?`, `visibility`, `is_favorite_list`, `deleted_at?`. Externe ID je Anbieter und Kanal eindeutig. |
| `playlist_items` | `playlist_id`, `song_id`, `position`, `duration_seconds?`. Eindeutige Position je Liste. Manuelle und importierte Listen verwenden denselben Katalog. |
| `playlist_keywords` | Schlüssel aus Kanal, `playlist_id` und normalisiertem `keyword`. Ein Stichwort darf zu mehreren Listen führen. |

Beim Import wird die Video-ID aus der URL normalisiert. Entfernen eines Listeneintrags löscht keinen Song. Jede Request-Quelle prüft Sperre, Aktivität und offene Dubletten.

**D2 – Historische Verweise.** Bei referenzierten Songs setzt die Löschaktion `is_inactive = 1`, bei referenzierten Playlists `deleted_at` auf den Löschzeitpunkt. Die IDs und Verknüpfungen bleiben bestehen. Fremdschlüssel von Requests auf Songs und Quellplaylists verhindern das physische Löschen einzelner referenzierter Datensätze. Die aktive Auswahl einschließlich Stichwort- und Zufallssuche filtert deaktivierte Einträge aus. Archiv und Statistik verwenden diesen Filter nicht. Die bestätigte Kanallöschung entfernt die abhängigen Daten gemeinsam.

## 5. Queue und Historie · Q1–Q8

| Tabelle | Wesentliche Felder und Regeln |
|---|---|
| `requests` | `origin_session_id`, `song_id`, `requested_at`, `requester_name`, `channel_user_id?`, `source`, `playlist_id?`, `service_key_id?`. Der Anzeigename wird bei Annahme festgehalten. |
| `queue_entries` | `session_id`, `request_id`, `song_id`, `position`, `state`, `previous_entry_id?`, `artist_snapshot`, `title_snapshot`, `url_snapshot?`. Eindeutig je Session und Request. Ein Vorgänger hat höchstens einen Nachfolger. |
| `playbacks` | `entry_id`, `played_at`, `played_by`, `reverted_at?`, `reverted_by?`. Höchstens eine nicht zurückgenommene Wiedergabe je Eintrag. Neue Wiedergabe nach Korrektur erzeugt eine neue Zeile. |

**Freitext.** Ein nicht leerer Anzeigename ist immer erforderlich. Fehlt die bestätigte Identität, bleibt `channel_user_id` leer. Das Backend verknüpft Freitext auch später nicht automatisch über den Namen. Persönliche Buchungen und Sub-Vorteile erfordern eine bestätigte Identität. Eine Moderations-Prio bleibt möglich.

**Historie.** Die Songfelder des Eintrags werden spätestens beim Abschluss auf den sichtbaren Stand gesetzt und danach eingefroren. Für den Dublettenschutz führt der Eintrag auch `song_id`. Ein gemeinsamer Fremdschlüssel auf `requests(channel_id, id, song_id)` verhindert abweichende Songs.

| Zustand von `queue_entries.state` | Bedeutung |
|---|---|
| `open` | In der aktiven Session verfügbar |
| `played` | Gültige Wiedergabe vorhanden |
| `removed` | Vor dem Abschluss entfernt |
| `archived` | Beim Abschluss ungespielt beendet |
| `carried` | Als normaler Wunsch für die Folgesession ausgewählt |

**Abschluss und Übernahme.** Nur offene normale Einträge können zu `carried` werden. Bei der nächsten manuellen Eröffnung kopiert das Backend diese Einträge aus der unmittelbar vorherigen Session in ihrer bisherigen Reihenfolge. Die neuen Zeilen erhalten dieselbe Request-ID und den Verweis auf den Vorgänger. Eine weitere Übernahme ist nach demselben Verfahren möglich. Archivierte Zeilen bleiben unverändert.

**Reihenfolge.** Offene Prios stehen vor normalen Wünschen. Innerhalb der Gruppe entscheiden Position und ID. `top` berücksichtigt ausschließlich offene Prios, `last` den ursprünglichen Eingang, `previous` die letzte gültige Wiedergabe und `random` nur offene normale Wünsche. Für `last` und `previous` wird jeweils nur die aktive Session betrachtet.

**Statistik.** Neue Wünsche zählen anhand von `requests.origin_session_id`. Wiedergaben zählen anhand gültiger `playbacks` in der jeweiligen Session. Die Rücknahme wird protokolliert und öffnet den Eintrag wieder. Gibt es bereits einen offenen Wunsch desselben Songs, schlägt die Korrektur als Ganzes mit einem Konflikt fehl. Die Moderation kann den Konflikt vor einem erneuten Versuch auflösen.

## 6. Prio und Guthaben · P1–P4

| Tabelle | Wesentliche Felder und Regeln |
|---|---|
| `priority_grants` | `entry_id`, `session_id`, `channel_user_id?`, `source` aus `points / sub_free / moderation`, `granted_at`, `granted_by`, `released_at?`, `release_reason?`. Höchstens eine nicht freigegebene Prio je Eintrag. |
| `point_entries` | `channel_user_id`, ganzzahliges `delta`, `reason`, `created_at`, `grant_id?`, `source_event_id?`, `reverses_id?`, `actor`. Buchungen werden angefügt. Eine Erstattung verweist eindeutig auf die ursprüngliche Belastung desselben Kontos. |
| `source_events` | `provider`, `external_id`, `event_type`, `channel_user_id?`, `quantity`, `occurred_at`, `rule_snapshot`, `awarded_points`. Eindeutig je Kanal, Anbieter und externer ID, auch bei null Punkten. |

- **Prio vergeben.** Der Dienst prüft Session, Prio-Freigabe und Berechtigung. Das persönliche Kontingent prüft er nur bei Zuschauer-Prios. Er gleicht Session und Requester mit dem Eintrag ab. Bei Zuschauer-Prios verwendet er zuerst den freien Sub-Vorteil, sonst einen Punkt. Für eine Moderations-Prio setzt er `source = moderation` und speichert in `granted_by` die Identität des Inhabers, Moderators oder externen Schlüssels. Die Vergabe erzeugt keine Kontobuchung und benötigt kein bestätigtes Requester-Konto. Die gültige Vergabe bestimmt den Prio-Status. Zusätzliche Prio-Flags entfallen.
- **Kontingent.** Gültige Vergaben aus Punkten oder Sub-Vorteil zählen je Konto und Session, auch nach Wiedergabe. Bei Rückstufung oder Entfernung vor Wiedergabe endet die Vergabe. Eine spätere erneute Priorisierung erhält eine neue Vergabe-ID. Damit können beide Vorgänge getrennt erstattet werden.
- **Abschluss.** Offene Prios werden archiviert. Bezahlte Prios erhalten eine Gegenbuchung. Die historische Prio bleibt im Archiv sichtbar. Die nächste Session hat eine eigene ID und damit einen neuen Gratisvorteil und eine eigene Zählung.
- **Guthaben (D3).** Die Summe aller Buchungen pro Kanalkonto ist der Kontostand. Abbuchungen dürfen ihn nicht negativ machen. Bei gesetztem Limit gilt für reguläre Gutschriften `min(Betrag, max(0, point_cap − Guthaben))`. Ohne Limit gilt der volle Betrag. Erstattungen entsprechen immer der ursprünglichen Belastung, auch oberhalb des Limits. Manuelle Korrekturen speichern Grund und ausführenden Akteur auch dann, wenn ein Moderator oder ein externer Schlüssel die Buchung auslöst.
- **Vergabe.** Follow zählt einmal je Kanalkonto, Raid einmal je Ereignis. Bits ab Schwelle ergeben den festgelegten Betrag einmal je Ereignis. Bei Gift Subs gilt ganzzahlige Division von `Anzahl × Zähler` durch `Nenner`. Für 0,2 wird 1/5 gespeichert. Vier und ein separat geschenkter Sub ergeben zusammen 0 Punkte, fünf im selben Ereignis ergeben 1 Punkt.

## 7. Wiederholungen und Live-Ereignisse · I1–I2

| Tabelle | Schlüssel und Inhalt |
|---|---|
| `operations` | Eindeutig je Kanal, `actor` und `operation_id`. Enthält `input_hash`, `result`, `created_at`. Der Vergleich umfasst Aktion, Ziel und Nutzdaten. |
| `channel_events` | Schlüssel aus Kanal und `seq`. Enthält `type`, `occurred_at`, `payload`, `visibility`. Für öffentliche Abonnenten nur freigegebene Felder ausgeben. |

Eine schreibende Aktion verwendet eine kurze Transaktion mit `BEGIN IMMEDIATE`. Nach der Rechteprüfung wird zuerst die Vorgangs-ID geprüft, dann ein relatives Ziel wie `top` aufgelöst. Die Transaktion speichert alle Änderungen, das Ergebnis und die Ereignisse. Eine Wiederholung liefert das bisherige Ergebnis. Abweichender Inhalt unter derselben ID wird abgelehnt.

Die Sequenz wird in `channels.last_event_seq` innerhalb derselben Transaktion erhöht. Erst nach Commit erfolgt die Zustellung. Nach 24 Stunden dürfen Live-Ereignisse entfallen. Bei einer Lücke liefert die API einen neuen Zustand mit zugehöriger Sequenz aus derselben Lesetransaktion. Buchungen, Quell-IDs und Vorgangs-IDs bleiben davon unabhängig.

## 8. Integritätsregeln und Indizes

Die folgenden SQLite-Indizes illustrieren die wichtigsten Garantien. Die Tabellendefinitionen und Migrationen sind nicht Teil dieses Entwurfs.

```sql
CREATE UNIQUE INDEX one_active_session ON sessions(channel_id)
  WHERE ended_at IS NULL;
CREATE UNIQUE INDEX one_open_song ON queue_entries(channel_id, song_id)
  WHERE state = 'open';
CREATE UNIQUE INDEX one_successor ON queue_entries(previous_entry_id)
  WHERE previous_entry_id IS NOT NULL;
CREATE UNIQUE INDEX one_playback ON playbacks(entry_id)
  WHERE reverted_at IS NULL;
CREATE UNIQUE INDEX one_priority ON priority_grants(entry_id)
  WHERE released_at IS NULL;
CREATE UNIQUE INDEX one_sub_free ON priority_grants(session_id, channel_user_id)
  WHERE source = 'sub_free' AND released_at IS NULL;
CREATE UNIQUE INDEX one_refund ON point_entries(reverses_id)
  WHERE reverses_id IS NOT NULL;
CREATE UNIQUE INDEX one_debit ON point_entries(grant_id)
  WHERE reason = 'priority_debit';
CREATE UNIQUE INDEX one_follow_award ON source_events(channel_id, channel_user_id)
  WHERE event_type = 'follow';
CREATE INDEX queue_order ON queue_entries(session_id, state, position, id);
CREATE INDEX account_history ON point_entries(channel_user_id, id);
CREATE INDEX session_quota ON priority_grants(session_id, channel_user_id, released_at);
```

Zusätzliche Prüfungen im Dienst betreffen den aktiven Sessionbezug, die zulässigen Zustandswechsel, das persönliche Limit, die Deckung vor Abbuchung und die Zuordnung einer Erstattung zur Belastung. Ein Fehler verwirft die gesamte Aktion.

## 9. Übernahme aus main · 37928fa

Vor dem Import die tatsächlichen Tabellen und Spalten einer gesicherten Kopie mit dem [Main-Abgleich](SMUBot-v2.md) vergleichen. Keine Tabellen aus dev voraussetzen. Bei der Übernahme bestehender Kanäle Sichtbarkeit, Aktivierung und zentrale Zugänge explizit prüfen.

| Bisherige Daten | Vorgehen |
|---|---|
| `active_channels`, `twitch_users`, `users` | Interne Kanal- und Benutzer-IDs erhalten. Bestätigte Twitch-IDs global zusammenführen. Bei `__playlist__` den historischen Namen mit leerer Kontoreferenz übernehmen. Keine Quellplaylist aus dem Song erraten. Keine Identität aus Namen erraten. |
| `channel_settings`, `channel_moderators` | `max_requests_per_user = -1` wird NULL. Historische Nullwerte als Zahl prüfen, da main bei 0 die Limitprüfung überspringt. `queue_closed` und `prio_only` auf einen Modus abbilden. Bei `allow_bumps` die bisher fehlende Durchsetzung berücksichtigen. Widersprüche ausweisen. Moderationsrechte vor Freigabe bei Twitch aktualisieren. |
| `stream_sessions`, `requests` | Session- und Request-IDs erhalten. Pro bisherigem Wunsch einen Queue-Eintrag erzeugen. Fehlende Zuordnungen, mehrere aktive Sessions und offene Dubletten vor dem Import klären. |
| `played`, alte Zähler | Bekannte Wiedergaben übernehmen. Nur bei Altimport darf die Spielzeit unbekannt bleiben. Keine Anfragezeit als Spielzeit einsetzen. Unbekannte Zeiten separat ausweisen und bei zeitlicher Auswahl ausschließen. |
| `prio_points`, `user_stream_state`, `events` | Guthaben als Eröffnungsbuchung übernehmen. Historische Events nicht erneut vergüten. Offene Belastungen und verbrauchte Gratisvorteile abgleichen. Bei unklarer Herkunft keine automatischen Erstattungen erfinden. |
| Songs, Playlists und Listeneinträge | Interne IDs und Reihenfolge erhalten. `playlists.playlist_id` ist die externe ID, `playlist_items.playlist_id` die interne Referenz. Fehlende Katalogeinträge ergänzen. Konflikte bei Video-IDs protokollieren und Verweise vor einer Zusammenführung prüfen. |

**Prüfliste für main.** Doppelte Paare aus Kanal und Twitch-ID, Eigentümerkonflikte, verwaiste Datensätze und den automatisch erzeugten `example_channel` vor Freigabe ausweisen. `admin` als Prio-Quelle entspricht `moderation`. Bei widersprüchlichen Flags oder fehlenden Buchungsbelegen keine Belastung rekonstruieren. Bestehende Guthaben als Anfangssaldo erfassen. Das Archiv enthält keine zuverlässig rekonstruierbaren früheren Songtitel oder Anzeigenamen. Verfügbare Werte als Stand der Übernahme kennzeichnen.

**Zugänge.** `join_active`, `authorized` und `channel_bot_state` vor dem ersten Bot-Start prüfen. Keine alten Kanalschlüssel als neue Dienstrechte übernehmen. Weiterverwendete OAuth-Freigaben auf Konto und Scopes prüfen, andernfalls neu autorisieren. Anmeldecookies nicht übernehmen.

**Freigabe der Migration.** Zuerst eine Kopie sichern und die Wiederherstellung testen. Möglichst an einer abgeschlossenen Session umstellen. Fehlende historische Akteure als unbekannt kennzeichnen. Pro Kanal IDs, Zuordnungen, Guthaben, Wünsche, Wiedergaben und Playlists vergleichen. Abweichungen zwischen alten Zählern und belegbaren Einträgen dokumentieren. Fremdschlüsselprüfung und Integritätsprüfung müssen fehlerfrei sein.

## 10. Prüfbeispiele für die spätere Implementierung

1. Zwei parallele Starts desselben Kanals lassen genau eine aktive Session zu. Zwei Kanäle können gleichzeitig denselben Song führen.
2. Derselbe Wunsch durchläuft drei Sessions. Er zählt einmal als Wunsch und bei Wiedergabe in der dritten Session genau einmal als gespielt.
3. Ein freier Name entspricht einem vorhandenen Twitch-Anzeigenamen. Weder Guthaben noch persönliche Statistik des Kontos ändern sich.
4. Prio vergeben, zurücknehmen, erneut vergeben und dann zweimal abschließen. Jede Belastung hat genau eine Gegenbuchung. Es entsteht kein Gewinn.
5. Eine gespielte Gratis-Prio bleibt bis zum Sessionende verbraucht. Eine vor der Wiedergabe zurückgenommene Gratis-Prio wird wieder verfügbar.
6. Zwei Aufrufe derselben Vorgangs-ID für `top` betreffen denselben Eintrag. Nach Ablauf der Live-Historie darf eine erneute Event-Zustellung keine zweite Vergütung auslösen.
