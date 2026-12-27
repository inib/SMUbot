# SMUBot 2.0 – Pflichtenheft Backend und API

**Version 0.9 · Entwurf vom 27.12.2026**

Abschnitte 1 und 2 halten die bestätigten Vorgaben fest. Abschnitt 3 beschreibt die vorgeschlagene technische Umsetzung. Abschnitt 4 enthält Abnahmefälle. Der Umfang endet an der API. Bot, Oberflächen und lokale Musikverarbeitung werden separat geplant.

## 1. Verbindliche Grundsätze

- **Datenhoheit.** Ausschließlich das Backend liest und schreibt die SMUBot-Datenbank. Es verwaltet Einstellungen, Identitäten, Berechtigungen und fachliche Regeln. Alle Tools beziehen ihren Zustand über die API und melden Aktionen oder externe Ereignisse dorthin zurück.
- **Einfacher Anschluss.** Für den Betrieb eines Tools genügen API-Basis-URL und gegebenenfalls eine Anmeldung oder ein Zugangsschlüssel. Weitere Serveradressen, gemeinsam genutzte Dateien, Datenbankzugänge und lokal nachgebaute Geschäftsregeln entfallen.
- **Übersichtlicher Aufbau.** Fachbereiche erhalten eigene Module. HTTP-Verarbeitung, fachliche Entscheidungen, Speicherung und externe Anbindungen bleiben getrennt.

## 2. Fachliche Anforderungen

### Zugriff und Zuständigkeiten

| ID | Bereich | Regel |
|---|---|---|
| A1 | Sichtbarkeit | `public` erscheint im Verzeichnis. `unlisted` ist der Standard und erlaubt Lesen per Direktlink. `private` verlangt eine Berechtigung. Diese Regeln gelten auch für Archive und Live-Daten. SMUBot-Overlays stehen nur bei `public` und `unlisted` zur Verfügung. Die freigegebene Queue zeigt Datum, Reihenfolge, Songdaten, Prio-Status, Bearbeitungsstand und Anzeigenamen. |
| A2 | Zentrale Tools | Die Registrierung richtet feste Zugriffsrechte für den zentralen Chatbot und die bereitgestellten Management-Panels automatisch ein. Diese gelten bei jeder Sichtbarkeit. Kanäle können sie weder ändern noch deaktivieren oder löschen. Die Rechte der angemeldeten Person bleiben maßgeblich für Bedienaktionen. |
| A2 | Externe Tools | Der Inhaber kann je Kanal mehrere eigene Dienstschlüssel mit einzeln wählbaren Aktionen erstellen, ändern und widerrufen. Zentrale Zugänge sind davon unabhängig. |
| A2 | Betreiber | Die Systemverwaltung einschließlich ihrer API ist separat geschützt, etwa durch den vorgeschalteten Webserver. Der Betreiber benötigt dafür kein Twitch-Konto. |
| A2 | Kanalverwaltung | Nur der über Twitch angemeldete Inhaber verwaltet Sichtbarkeit, Overlays, Toolzugänge, Schlüssel, Kanalregeln und automatische Vergabesätze und darf den Kanal löschen. |
| A2 | Queueverwaltung | Kanalinhaber und berechtigte Twitch-Moderatoren haben identische Rechte für Queue, Sessions, Songs, Playlists und persönliche Punktekonten einschließlich manueller Korrekturen. Die API liefert alle zugänglichen Kanäle mit den jeweils zulässigen Aktionen. Dieselbe Person kann in A Inhaber und in B Moderator sein. |
| A2 | Späterer Ausbau | Zuschauer sollen über Twitch-Login eigene Requests verwalten können. Die API muss die Zuordnung zum Requester bereits jetzt speichern. |
| A3 | Twitch-Rollen | Das Backend ermittelt und aktualisiert Inhaber-, Moderator-, VIP- und Sub-Status kanalbezogen über Twitch. Es gibt keine parallele lokale Rollenpflege. VIP- oder Sub-Status allein verleiht keine Verwaltungsrechte. |
| A4 | Anmeldesitzung | Ausloggen beendet die Anmeldesitzung und erhält Kanal und Daten. „Kanal trennen“ bedeutet Kanallöschung und ist eine eigene Aktion des Inhabers. Die API weist vorab die betroffenen Daten aus und verlangt eine ausdrückliche Löschbestätigung. |
| A4 | Neue Scopes | Fehlen bei einer Abfrage neu erforderliche Twitch-Berechtigungen, beendet das Backend die betroffene Anmeldesitzung automatisch und fordert eine erneute Anmeldung mit den benötigten Scopes an. Kanal und Daten bleiben erhalten. |

### Sessions

Eine **Session** ist der Zeitraum, in dem ein Kanal seine Queue führt. Sie hat eine eigene ID und ist unabhängig von der Twitch-Anmeldung und dem Twitch-Livestatus. Pro Kanal kann höchstens eine Session aktiv sein.

- **S2 – Start und Dauer.** Inhaber oder berechtigte Moderatoren starten und beenden eine Session ausdrücklich. SMUBot überwacht dafür keinen Twitch-Livestatus. Eine Session kann beliebig lange aktiv bleiben. Tageswechsel, Abmeldung, Verbindungsabbrüche und Neustarts ändern weder die Session noch ihre Vorteile und Limits. Das Schließen der Request-Annahme lässt die Session aktiv. Zwischen zwei Sessions werden keine neuen Requests angenommen.
- **S1 / Q1 – Abschluss.** Der Abschluss archiviert die Queue mit ihrem letzten Stand und zählt keine zusätzliche Wiedergabe. Er startet keine neue Session. Inhaber oder Moderation entscheiden beim Abschluss, ob offene normale Wünsche beendet oder für die nächste Session vorgemerkt werden.

| Stand beim Abschluss | Behandlung |
|---|---|
| Gespielt | Archivieren, keine Erstattung |
| Offen, Prio mit Punkten bezahlt | Archivieren, eingesetzte Punkte genau einmal erstatten |
| Offen, kostenlose Sub-Prio oder Moderations-Prio | Archivieren, keine Gutschrift |
| Offen, normaler Wunsch | Je nach Auswahl archivieren oder zusätzlich in die nächste Session übernehmen |

- **S3 – Folgesession.** Alle Kanaleinstellungen behalten ihren Wert vom Abschluss, einschließlich Annahmestatus, Prio-Freigabe, Limits und Vergaberegeln. War die Annahme offen, ist sie mit dem nächsten manuellen Start wieder offen. Guthaben bleibt einschließlich Erstattungen erhalten. Nur die Nutzung der kostenlosen Sub-Prio wird zurückgesetzt. Das persönliche Prio-Limit bleibt konfiguriert. Für seine Auslastung zählen nach Q4 ausschließlich Prios der jeweiligen Session.

### Requests und Reihenfolge

- **Q2 – Zuordnung.** Jeder Wunsch, auch aus einer Playlist, enthält eine Requester-Angabe. Externe Tools dürfen eine Twitch-Identität oder einen freien Anzeigenamen übermitteln. Freitext erfordert keine Twitch-Abfrage. Er wird als unbestätigt gespeichert und auch bei Namensgleichheit keinem Twitch-Konto zugerechnet. Der Wunsch zählt in Queue und Songstatistik. Allein der Name begründet weder Kontobuchungen noch persönliche Twitch-Statistiken oder Rechte. Tool und Playlist bleiben separate Quellenangaben.
- **Q3 – Annahmestatus.** Während einer aktiven Session erlaubt `open` neue normale und freigegebene Prio-Requests. `closed` sperrt alle neuen Requests. `priority_only` erlaubt ausschließlich neue Prio-Requests und setzt `allow_priority=true` voraus. Persönliche Limits und weitere Annahmeregeln gelten weiterhin.
- **Q3 – Prio.** Der Kanalschalter `allow_priority` gilt für alle, einschließlich Inhaber und Moderation. Ist er aus, sind direkte Prio-Requests und nachträgliche Hochstufungen gesperrt. Normale Wünsche können weiterhin direkt als gespielt markiert werden.
- **Q4 – Limit.** Pro Kanal ist die Zahl der Zuschauer-Prios je Benutzer und Session einstellbar. Standard sind drei. Alle dürfen gleichzeitig offen sein. Gespielte Prios zählen weiter. Rücknahme vor Wiedergabe gibt den Platz frei. Moderations-Prios durch Inhaber, Moderatoren oder berechtigte externe Tools verbrauchen weder Punkte noch Gratisvorteil oder persönliches Kontingent.
- **Q5 – Wiedergabe.** Die API führt offene Prios zuerst. Ohne offene Prio bestimmt das Backend keinen nächsten Song. Inhaber und Moderation können einen normalen Wunsch gezielt priorisieren oder direkt spielen, auch in Eingangsreihenfolge. Die Reihenfolge der Wiedergabe und ihre Kommunikation liegen beim Kanal. Es gibt keinen konfigurierbaren Wiedergabemodus.
- **Q6 – Auswahl.** `top` liefert die erste offene Prio oder kein Ergebnis. `last` bezeichnet den zuletzt eingegangenen offenen Wunsch, `previous` den zuletzt gespielten nach Spielzeit. `random` zieht auf ausdrückliche Anfrage aus den offenen normalen Wünschen. Eine Auswahl allein ändert weder Prio noch Spielstatus.
- **Q7 / D1 – Katalog und Dubletten.** Jeder Kanal führt seinen eigenen Songkatalog mit eigenen Metadaten, Tags, Sperren und Statistiken. Dieselbe Video-ID verweist innerhalb eines Kanals auf denselben Song. Andere Versionen können getrennt geführt werden. Je Song ist höchstens ein Wunsch gleichzeitig offen. Gesperrte und inaktive Songs werden bei jeder Quelle abgelehnt.
- **D2 – Löschen im Katalog.** Beim Löschen eines bereits in einer Session verwendeten Songs oder einer dort verwendeten Playlist wird der Eintrag deaktiviert. Er verschwindet aus der aktiven Suche und Auswahl für neue Requests. Archiv, Statistik und bestehende Verweise bleiben erhalten. Die bestätigte Löschung eines ganzen Kanals nach A4 ist davon ausgenommen.
- **Q8 – Korrekturen.** Eine Wiedergabe wird mit Spielzeit einmal gezählt. Eine protokollierte Rücknahme öffnet den Wunsch wieder und korrigiert die Wiedergabestatistik. Wünsche und Wiedergaben werden getrennt nach Song, Benutzer, Kanal, Session und Zeitraum gezählt.

### Punkte und Vorteile

- **P1.** Ein Sub erhält pro Kanal und Session eine kostenlose Prio. Sie wird vor Punkten verbraucht. Der erste Request bringt keinen zusätzlichen Punkt. Ungenutzte Gratisvorteile verfallen beim Sessionabschluss.
- **P2.** Der Kanalinhaber legt die Vergaberegeln fest. Ausgangswerte für Follow und Raid sind je ein Punkt, beim Follow einmal je Benutzer und Kanal, beim Raid einmal je Ereignis. Ab 200 Bits gibt es einen Punkt je Ereignis.
- **P2 – Gift Subs.** Der Kanalinhaber kann einen dezimalen Punktesatz pro geschenktem Sub festlegen. Das Backend multipliziert die Anzahl der Gift Subs eines einzelnen Ereignisses mit dem Satz und rundet das Ergebnis auf ganze Punkte ab. Es rechnet dezimal exakt, speichert nur ganzzahlige Guthaben und überträgt keine Bruchteile auf spätere Ereignisse.
- **P3.** Bei Rückstufung, Entfernen, Leeren oder Sessionabschluss wird für einen ungespielten Wunsch eine bezahlte Prio genau einmal erstattet. Ein Gratisvorteil wird nur innerhalb der noch aktiven Session wieder frei. Durch die Moderation vergebene Prios kosten keine Punkte.
- **P4 / D3.** Guthaben bleibt über Sessions hinweg erhalten. Ein gesenktes Limit kürzt keinen Bestand. Erstattungen werden auch über das Limit hinaus vollständig gebucht. Solange das Guthaben die Obergrenze erreicht oder überschreitet, gibt es keine regulären Gutschriften. Darunter wird höchstens bis zur Obergrenze gutgeschrieben. Ein Limit von null sperrt reguläre Gutschriften.

### Schnittstellen

- **I1.** Alle Tools verwenden ab dem Wechsel ausschließlich die neue API. Es gibt keine Übergangsrouten. GET liest ohne Zustandsänderung an Queue oder Fachdaten. Zugangsschlüssel werden im Header übertragen.
- **I2.** Server-Sent Events (SSE) mit Ereignis-ID sind der Standard. Bei Bedarf kann ein WebSocket dieselben Ereignisse liefern. Verpasste Ereignisse sind 24 Stunden abrufbar. Bei einer älteren Lücke fordert die API einen vollständigen Neuabruf an. Die Buchungshistorie wird unabhängig davon aufbewahrt.

## 3. Technischer Vorschlag

**API-Vertrag.** `GET /api` liefert Version, Betriebsbereitschaft, Anmeldeverfahren und relative Links zu Anmeldesitzung, Sessions, Kanälen, Ereignissen und OpenAPI. Der Kanalzustand enthält Session-ID, Annahmestatus, Reihenfolge, nächsten Eintrag und Ereignisstand. Private Felder wie Guthaben, Twitch-IDs und Rollen werden nur berechtigt ausgeliefert. Dieselben Regeln gelten für Live-Ereignisse. Fehler enthalten HTTP-Status und stabilen Code, etwa `REAUTH_REQUIRED` bei fehlenden Scopes.

**Autorisierung.** Der Betreiberzugang schützt auch direkte API-Aufrufe. Dienstschlüssel werden auf Kanal und erlaubte Aktionen begrenzt. Jedes Tool erhält seine Daten über die API. Vom Tool mitgelieferte Rollen gelten nicht als Nachweis. Das Backend aktualisiert Twitch-Daten regelmäßig und bei Änderungen.

**Datenmodell.** Ein Song ist ein Katalogeintrag. Ein Request behält ID, Requester und Eingangszeit bei Änderungen. Eine Zuordnung je Session hält den jeweiligen Abschlussstand fest. Damit kann ein übernommener Wunsch in der Folgesession gespielt werden, ohne das vorherige Archiv zu verändern. Die Prio-Herkunft unterscheidet Guthaben, Gratisvorteil und Moderation.

**Funktionen.** Je Kanal höchstens eine aktive Session. Die API unterstützt Start und Abschluss, Annahme und Entfernung, Priorisierung und Rückstufung, Verschieben, Überspringen, Leeren und Wiedergabe. Hinzu kommen Songsuche und -pflege, manuelle und importierte Playlists, Favoriten, Sichtbarkeit, Stichwörter, Kanal- und Systemeinstellungen, Dienststatus und Betriebslogs.

**Konsistenz.** Eine Aktion speichert Request, Punktebuchung, Statistik und Ereignis gemeinsam oder verwirft alle Änderungen. Buchungen enthalten Grund, Betrag, Zeitpunkt und Referenz. Limits gelten auch bei parallelen Aktionen. Dieselbe Vorgangs-ID mit gleichem Inhalt liefert das ursprüngliche Ergebnis, auch bei `top` oder `random`. Abweichende Inhalte unter derselben ID werden abgelehnt. Externe Ereignisse werden anhand ihrer Quell-ID nur einmal verbucht. Ereignisse erhalten fortlaufende IDs je Kanal und werden erst nach erfolgreicher Speicherung veröffentlicht.

Ein Backend-Prozess mit fachlich getrennten Modulen genügt zunächst. FastAPI, SQLAlchemy und SQLite können bleiben.

| Vorgeschlagener Pfad | Verantwortung |
|---|---|
| `backend/main.py` | Anwendung starten und Module verbinden |
| `backend/api/` | Routen und Ein-/Ausgabeformate je Fachbereich |
| `backend/services/` | Geschäftsregeln für Queue, Punkte, Sessions, Songs, Playlists, Kanäle und Ereignisse |
| `backend/core/` | Konfiguration, Zugriffskontrolle und gemeinsame Fehlercodes |
| `backend/db/` | Datenmodelle, Abfragen, Transaktionen und versionierte Migrationen |
| `backend/integrations/` | Twitch, YouTube und weitere externe Anbieter |
| `tests/backend/` | Regel-, API-, Parallelitäts- und Migrationstests mit eigener Datenbank |


Import und Start erzeugen keine Beispieldaten. Vor der Umstellung werden Sicherung, Migration und Wiederherstellung an einer Kopie geprüft. Bestehende IDs, Zuordnungen, Guthaben, Playlists und Archive bleiben erhalten. Fehlende historische Spielzeiten bleiben unbekannt.

## 4. Abnahmefälle

- Zwei Kanäle führen dieselbe Video-ID. Änderungen oder Sperren in einem Kanal lassen den anderen unverändert.
- Nach dem Löschen eines archivierten Songs und seiner Quellplaylist bleiben beide im historischen Request nachvollziehbar. Beide entfallen aus der aktiven Auswahl.
- Bei einem Limit von 10 sinkt das Guthaben durch eine Prio von 9 auf 8. Nach einer Gutschrift von 2 und der Erstattung steigt es auf 11. Bei 11 und 10 bleiben reguläre Gutschriften gesperrt. Bei 9 wird von 2 angebotenen Punkten nur 1 gutgeschrieben.

- Nur öffentliche Kanäle erscheinen im Verzeichnis. Ohne Anmeldung sind aktuelle und vergangene Queues von `public` und per Direktlink von `unlisted` lesbar. Bei `private` sind auch über bekannte Links keine Daten ohne Berechtigung abrufbar.
- Ein neuer Kanal hat sofort alle zentralen Anbindungen. Wiederholte Registrierung erzeugt keine Duplikate. Widerruf aller externen Schlüssel und Umstellung auf `private` erhalten die zentralen Rechte.
- Ein Inhaber von A mit Moderationsrechten in B sieht beide Kanäle, verwaltet beide Queues und darf nur A konfigurieren. Nach Entzug und Aktualisierung der Twitch-Rechte verliert er die Queueverwaltung für B.
- Ein neuer erforderlicher Scope führt bei fehlender Zustimmung zur Abmeldung und erneuten Autorisierungsaufforderung. Kanal und Archive bleiben erhalten. Die Betreiberverwaltung funktioniert ohne Twitch-Login.
- Beim Abschluss wird eine offene bezahlte Prio auch bei wiederholtem Abschlussaufruf genau einmal erstattet. Gespielte Prios, Gratis- und Moderations-Prios führen zu keiner Gutschrift. Nur offene normale Requests können übernommen werden. Ihre spätere Wiedergabe verändert das vorherige Archiv nicht.
- Ein Sub nutzt die Gratis-Prio vor Mitternacht. Nach Tageswechsel und erneuter Anmeldung in derselben Session bleiben Gratis-Prio und ein Platz im persönlichen Kontingent verbraucht. Erst mit einer neuen Session ist die Gratis-Prio erneut verfügbar.
- Nach dem Abschluss existiert bis zum manuellen Start keine aktive Session. Die nächste Session übernimmt alle Einstellungen unverändert. Das gilt sowohl bei zuvor offener als auch bei geschlossener Annahme.
- Ein externer Playlist-Wunsch mit freiem Namen wird ohne Twitch-Auflösung angenommen. Ein gleichnamiges Twitch-Konto bleibt unverändert. Zwei gleichzeitige Anfragen für denselben Song erzeugen höchstens einen offenen Wunsch.
- Bei drei erlaubten Prios können drei gleichzeitig offen sein. Nach einer Wiedergabe wird eine vierte abgewiesen. Die Ablehnung verbraucht weder Guthaben noch Gratisvorteil.
- Ohne offene Prio liefert `top` keinen Song. Auch bei deaktivierter Prio kann die Moderation einen normalen Wunsch direkt als gespielt markieren, aber nicht hochstufen. Die Rücknahme korrigiert die Spielstatistik ohne einen neuen Wunsch anzulegen.
- Ausloggen löscht keine Daten. Eine Kanallöschung ohne ausdrückliche Bestätigung wird abgewiesen.
- Bei aktiver Session, freigegebener Prio und erfüllten persönlichen Voraussetzungen akzeptiert `open` beide Request-Arten, `closed` keine und `priority_only` ausschließlich Prio-Requests. Die Kombination aus `priority_only` und deaktivierter Prio ist unzulässig.
- Bei einem Satz von 0,2 liefern einzelne Ereignisse mit vier, fünf und zehn Gift Subs jeweils 0, 1 und 2 Punkte vor Anwendung des Limits. Vier Gift Subs und ein weiterer in einem separaten Ereignis ergeben zusammen 0 Punkte. Eine zweite Zustellung derselben Quell-ID erhöht das Guthaben nicht.
- Die erste Sub-Prio verbraucht den Gratisvorteil. Eine bezahlte ungespielte Prio wird auch bei vollem Guthaben genau einmal erstattet.
- Nach einer Stunde Unterbrechung lassen sich Ereignisse nachladen. Nach 25 Stunden meldet die API bei einer abgelaufenen Lücke, dass der Zustand neu abzurufen ist.

- Moderatoren können Songs sperren, Playlists bearbeiten und Punkte mit Begründung korrigieren. Sie können weder Toolzugänge einsehen noch die Sichtbarkeit oder automatische Vergaberegeln ändern.
- Ein externer Schlüssel mit `queue.prioritize` vergibt auch bei leerem Guthaben eine kostenlose Prio. Bei deaktivierter Prio bleibt die Aktion gesperrt.
- Beim Wechsel auf `private` erhalten bestehende SMUBot-Overlays keine weiteren Daten. Die authentifizierte Queueverwaltung bleibt verfügbar.
- Eine Anmeldung für die Moderation legt keinen eigenen Kanal an. Erst die ausdrückliche Registrierung richtet ihn ein.
- Derselbe bestätigte Twitch-Benutzer behält bei einem Namenswechsel sein Kanalkonto. Parallele Erstkontakte erzeugen genau ein Konto. Fehlerhafte Identitätsdaten lösen keine Buchung aus.

Grundlage der Bestandsprüfung ist [main, 37928fa](https://github.com/inib/SMUbot/tree/37928fad5df82d7c3c6337b820b7dfbdf1ecb5a1). Abweichungen und noch offene Migrationsentscheidungen stehen im [Main-Abgleich](SMUBot-v2.md).

