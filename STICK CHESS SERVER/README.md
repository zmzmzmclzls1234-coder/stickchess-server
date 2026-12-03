# STICK CHESS 서버 (Render용)

이 폴더 하나가 서버 전체예요. 게임 페이지(`public/index.html`)와 랭크 온라인 서버(`server.js`)가 같이 들어 있어요.

- 랭크 매칭(큐), 7초 안에 상대가 없으면 자동으로 다른 상대와 게임
- 각자 10분 시계, 시간 초과 패배
- 기권, 무승부 제안/수락, 첫 수 30초 안에 안 두면 게임 취소(점수 변화 없음)
- 연결이 끊기면 45초 안에 다시 들어오면 이어서, 못 오면 패배
- Elo 랭크 점수 (시작 1000, Wood → Bronze → Silver → Gold → Platinum → Diamond → Master → Grandmaster)
- 서버가 모든 수를 검사해서 불법 수는 막아요

## Render에 올리는 법

Render는 파일을 바로 업로드할 수 없어서 GitHub를 거쳐야 해요.

1. GitHub에서 새 저장소를 만들고, 이 폴더 안의 파일을 전부 올려요 (`node_modules`, `data` 폴더는 빼도 돼요).
2. Render 대시보드 → **New** → **Web Service** → 방금 만든 GitHub 저장소 선택.
3. 설정:
   - Runtime: **Node**
   - Build Command: `npm install`
   - Start Command: `node server.js`
   - Instance Type: Free
4. **Deploy** 누르고 끝나면 `https://이름.onrender.com` 주소가 생겨요.
5. 그 주소로 들어가면 게임이 열리고, PLAY → ONLINE이 바로 그 서버로 연결돼요.

(저장소에 `render.yaml`이 있어서 **New → Blueprint**로 만들어도 같은 설정이 자동으로 들어가요.)

## 알아둘 점

- **무료 플랜은 15분 동안 아무도 없으면 서버가 잠들어요.** 다시 깨는 데 30~60초 걸려요. 그동안 큐를 돌리면 7초 뒤 자동 상대가 붙으니 게임은 바로 할 수 있어요.
- **무료 플랜은 재시작하면 랭크 점수 파일이 지워져요.** 점수를 계속 남기려면 Render에서 Disk를 붙이고(유료) 환경 변수 `DATA_DIR`을 디스크 경로(예: `/var/data`)로 설정하세요.
- 상태 확인: `https://이름.onrender.com/health`
- 바탕화면의 `STICK CHESS.html`이나 다른 사이트에서 이 서버를 쓰려면, 게임 파일 안의 `RANKED_SERVER` 값에 서버 주소를 넣거나 주소 뒤에 `?server=https://이름.onrender.com`을 붙이면 돼요.
