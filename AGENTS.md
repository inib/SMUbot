# SMUBot – Entwicklung im Repository

## Orientierung

- Für v2 gelten [Pflichtenheft](docs/Pflichtenheft-Backend.md), [Datenbankmodell](docs/Datenbankmodell-Backend.md), [API-Grundkonzept](docs/API-Grundkonzept.md) und [Endpunktkatalog](docs/API-Endpunktkatalog.md). Der [Architekturplan](docs/Technische-Architektur.md) trennt betriebsfähige Werkzeuge von geplanten Modulen.
- Vor Änderungen Branch, Arbeitsbaum und Abweichung zur vorgesehenen Basis prüfen. Bestehende Nutzeränderungen erhalten. Keine ungefragten Pushes, Deployments oder Wechsel des produktiven Portainer-Stacks.
- Kleine, fachlich abgeschlossene Änderungen mit zugehörigen Prüfungen bevorzugen. Bestehende Implementierungen suchen, bevor eine zweite Variante entsteht. Bei widersprüchlichen Regeln die konkrete Auswirkung benennen.

## Backend

- Die API besitzt die Datenhoheit. HTTP-Routen prüfen Ein- und Ausgabe und rufen Services auf. Services prüfen Zugriff, Kanal, Session und Geschäftsregeln. Datenzugriffe führen keine eigenständigen Commits aus.
- Eine Aktion speichert Änderungen, Punkte, Wiederholungsnachweis und Ereignisse atomar. Externe Aufrufe außerhalb der Schreibtransaktion ausführen. Ereignisse erst nach Commit zustellen.
- Twitch und andere Anbieter über austauschbare Adapter anbinden. Chataktionen immer mit bestätigtem Absender prüfen. Keine doppelte Verarbeitung durch parallele Chat-Eingänge.
- Eine SMUBot-Session ist unabhängig vom Twitch-Livestatus. Benutzeranmeldung, freier Anzeigename und bestätigte Twitch-Identität getrennt halten.
- Datenbankschema über versionierte Migrationen ändern. Keine Schemainitialisierung, Beispieldaten, Netzwerkzugriffe oder Hintergrunddienste beim Modulimport. Zeit, Zufall und Anbieterzugriff müssen im Test steuerbar sein.
- Für geänderte Geschäftsregeln und Fehlerfälle Regressionstests ergänzen. Vertrag und Dokumentation bei API-Änderungen mitpflegen. Prüfergebnisse und ausgelassene Tests getrennt nennen.

## Lokale Prüfungen

- Windows mit Python 3.12 verwenden. Unter Linux entspricht `python` im CI dem Windows-Aufruf `py -3.12`.
- `py -3.12 tools/check.py` prüft die Entwürfe und SQLite-Indizes ohne Anwendungsimport.
- Für v1 nur den isolierten Testweg aus der [lokalen Anleitung](docs/Technische-Architektur.md) verwenden. Der Altcode öffnet beim Import eine feste Datenbank und mehrere Tests löschen Tabellen. Kein ungezieltes Test-Discovery im Projektstamm.
- Nur synthetische Testdaten, eigene temporäre Datenbanken und lokale Testzugänge verwenden. Keine Zugangsdaten, echten Datenbanken oder Produktionslogs in Git, Testbilder oder Testausgaben aufnehmen.
