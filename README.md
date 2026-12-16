# hl-liq

Hyperliquid BTC 무기한의 **실제 포지션 청산 가격** 지도 (공개 데이터만 사용).

- `collect.py` — 30분마다 GitHub Actions가 실행. BTC 체결에서 지갑 주소를 모으고(웹소켓), 리더보드 상위 계정과 함께 `clearinghouseState`로 포지션·청산 가격을 조회해 가격 칸($20)별 롱·숏 청산 금액으로 합침.
- `data/latest.json` — 최신 지도. `bins` = [가격, 롱 청산 USD, 숏 청산 USD], `coverage` = 본 포지션 ÷ 전체 OI.
- `data/history.csv` — 실행마다 한 줄 요약.
- 모든 지갑을 다 보지는 못함 → 항상 `coverage`(커버율)를 같이 봐야 함.

차트: omthmi/trading-agents `agents/chart/` 방향성 페이지 "Hyperliquid 실제 청산" 섹션이 읽음.
