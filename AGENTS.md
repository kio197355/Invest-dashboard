# Project Agent Instructions (AGENTS.md)

이 폴더(`C:\Users\kio19\Desktop\AI Program\투자`)의 모든 에이전트 작업은 아래 Git 자동 업로드 규칙을 기본적으로 따른다.

## Auto Commit & Push Policy
- 이 프로젝트의 파일을 생성·수정·삭제하거나 데이터(`index.html`, `investment_agent_dashboard.html`, `state.json`, `update_data.py` 등)를 갱신한 경우, 별도의 추가 지시가 없더라도 작업 마무리 단계에서 반드시 다음을 실행한다:
  1. `git add -A`
  2. `git commit -m "<변경 사항 요약>"`
  3. `git push origin main`
- 원격 `origin/main`에 `github-actions[bot]` 자동 커밋이 쌓여 푸시가 거절되면, 로컬 파일을 절대 덮어쓰거나 되돌리지 않고 로컬 커밋을 유지한 상태에서 `git fetch origin main` 후 로컬 우선 병합(`-s ours` 또는 `-X ours`)으로 이력을 연결한 뒤 `git push origin main`을 완료한다.
- Windows 환경에서 `git`이 PATH에 잡히지 않으면 `$env:Path += ";C:\Program Files\Git\cmd"`를 적용한다.
- 원격 저장소: `origin` → `https://github.com/kio197355/Invest-dashboard.git` (`main` 브랜치)
- Git 사용자 설정: `kio197355` / `kio197355@users.noreply.github.com`
