# SMUBot 2.0 – Abgleich mit main

**27.12.2026 · [Geprüfter Commit 37928fa](https://github.com/inib/SMUbot/tree/37928fad5df82d7c3c6337b820b7dfbdf1ecb5a1)**

[SMUBot 2.0 – Pflichtenheft Backend und API (Entwurf)](Pflichtenheft-Backend.md)

[SMUBot 2.0 – Datenbankmodell (Entwurf)](Datenbankmodell-Backend.md)

[SMUBot 2.0 – API-Spezifikation, Teil A – Grundkonzept (Entwurf)](API-Grundkonzept.md)

[SMUBot 2.0 – API-Spezifikation, Teil B – Endpunktkatalog (Entwurf)](API-Endpunktkatalog.md)

[SMUBot 2.0 – Technische Architektur und lokale Tests](Technische-Architektur.md)

## Welche Entscheidungen bleiben bestehen?

Die fachlichen Regeln für Sessions, Prio, Punkte, Rollen und die API bleiben bestehen. Die frühere Analyse von `dev` ist keine Beschreibung des eingesetzten Systems. Der Stand in Portainer ist noch nicht bestätigt.

| Fundstelle in main | Bedeutung für v2 |
|---|---|
| `bot/bot_app.py`, `_subscribe_for_channel` | TwitchIO empfängt Chat per EventSub-WebSocket. Ein einziger Eingang genügt. Die Conduits und Webhook-Verarbeitung aus dev sind keine Voraussetzung. |
| `bot/bot_app.py`, `handle_prioritize` | Erst anlegen, dann löschen kann ID, Zähler und Limits verfälschen. Die Änderung am vorhandenen Queue-Eintrag bleibt richtig. |
| `backend_app.py`, `current_stream`, `archive_stream` | Lesen kann eine Session erzeugen und Archivieren startet eine neue. In v2 gilt ausschließlich der manuelle Start. |
| `update_request`, `mark_played`, `log_event` | Unterschiedliche Statistikpfade und die widersprüchliche Gift-Sub-Berechnung bestehen auch hier. Die v2-Regeln für Wiedergaben und Abrundung je Ereignis beibehalten. |
| `auth_session`, `auth_session_delete` | Automatische Kanalregistrierung bei passender Freigabe und umfassende Kontolöschung bei DELETE entfallen. Registrierung, Logout und gezielte Kanallöschung getrennt testen. |
| `search_users`, `list_users`, `tests/test_backend_users.py` | Zweimal GET auf denselben Benutzerpfad mit unterschiedlichen Zugriffsvorgaben. Der Bot behandelt fehlerhafte Listen durch erneute Benutzeranlage. In v2 eine geschützte Liste und serverseitige Zuordnung über die bestätigte Twitch-ID. |
| `queue_playlist_item`, `random_playlist_request` | Direkte Wünsche nutzen den Platzhalter `__playlist__`, zufällige den tatsächlichen Benutzer. Für neue Wünsche gilt immer die vereinbarte Requester-Regel. |
| `get_queue`, `get_stream_queue`, `stream_queue` | Queue und Archiv verlangen einen Kanalzugang. Beim Umstieg die Sichtbarkeit bestehender Kanäle bewusst festlegen. Andere v1-Leserouten haben abweichende Prüfungen. |
| `docker-compose.yml`, `run.sh` | Hostpfad `/mnt/alpenbot/data`, SQLite unter `/data/db.sqlite`. Keine produktiven Mounts in Tests. Twitch-App-Konfiguration kommt teilweise aus der Umgebung. |

Die in dev beobachteten schreibenden GET-Varianten und die Schlüsselwort-Routen für Queue-Aktionen fehlen auf main. Ihre Fehler sind daher kein Befund für main. Die neuen Auswahlmöglichkeiten, manuelle Playlists und Kanalregistrierung per API sind bewusste v2-Funktionen.

## Drei Punkte vor der Umsetzung

1. **Sichtbarkeit bei Übernahme.** Vorschlag für bestehende Kanäle ist `private` bis zur ausdrücklichen Freigabe. Dann bleiben Overlays zunächst aus. Für neue Kanäle gilt wie vereinbart `unlisted`.
2. **Zufallswunsch.** main verwendet bei fehlendem oder unbekanntem Stichwort `default`. Der Test `test_random_request_uses_default_keyword` deckt den Aufruf ohne Stichwort ab. Empfehlung für v2 ist `default` ohne Argument und eine klare Fehlermeldung bei einem unbekannten ausdrücklich genannten Stichwort.
3. **Zentraler Bot.** main nutzt App-Zugangsdaten aus Konfiguration bzw. Umgebung und ruft `/bot/config` ab. Der v2-Katalog sieht Kanalzuordnungen und Status vor, aber noch keinen vollständigen Twitch-Verbindungsaufbau für einen getrennten Prozess. Empfehlung ist ein zentral betriebener Twitch-Adapter mit serverseitig verwalteter Freigabe. Die Fachlogik bleibt im Backend. Vor dem Bot-Meilenstein festlegen, ob der Adapter im Backend oder als eigener Dienst läuft.

## Prüfumfang

Statischer Abgleich von Backend, Bot, Queue Manager, Compose, Tests und Modellen. 15 ORM-Modelle und 40 Testmethoden im geprüften Stand. Keine Aussagen über den Inhalt der produktiven Datenbank. Die konkreten Prüfungen für den Import stehen im [Datenbankmodell](Datenbankmodell-Backend.md).
