# Broken Arrow Matches

Архив статистики публичных матчей Broken Arrow. Один бой — один независимый JSON в формате Zstandard. Порог ELO не применяется. Поток воспроизведения игры в архив не входит.

## Как найти бой

Для ID `10291908` путь — [`battles/10291/10291908.json.zst`](battles/10291/10291908.json.zst). Номер папки — целая часть ID, делённого на 1000. Чтобы получить один бой, откройте файл на GitHub и нажмите **Download raw file**. Весь репозиторий скачивать не требуется.

```shell
zstd -d 10291908.json.zst
```

Для чтения в Python (`pip install zstandard`):

```python
import json
from pathlib import Path
import zstandard

path = Path("10291908.json.zst")
match = json.loads(zstandard.ZstdDecompressor().decompress(path.read_bytes()))
print(match["Id"], match["Date"])
for player in match["Summary"]["Participants"]:
    print(player["Id"], player["Name"], player.get("OldRating"))
```

## Поля

* `Id`, `Date`, `MapId`, `Duration`, `ClientVersion` — данные боя.
* `Summary.Participants` — игровые ID, никнеймы, рейтинги, страны и специализации участников.
* `Details.FightStatistic.Data` — статистика по ID игрока, включая `UnitData` с вызовами юнитов и их модификациями.
* `Details.Units`, `Details.UnitInfos`, `Details.UnitDeaths` — сведения о юнитах и событиях уничтожения.
