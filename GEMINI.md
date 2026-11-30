# Project Git Auto-Push Rules (GEMINI.md)

이 프로젝트(`C:\Users\kio19\Desktop\AI Program\투자`)는 GitHub Pages(`https://github.com/kio197355/Invest-dashboard.git`)와 연동된 투자 에이전트 대시보드입니다.

## 필수 자동 Git 동기화 규칙
1. **모든 작업 완료 시 자동 업로드:** 이 폴더 내 파일을 생성, 수정, 삭제하거나 `update_data.py` 실행으로 데이터가 갱신될 때마다 사용자의 별도 요청이 없더라도 반드시 아래 명령어를 자동 실행해 GitHub `origin main`에 반영한다.
   ```powershell
   git add -A
   git commit -m "<작업 내용을 요약한 명확한 커밋 메시지>"
   git push origin main
   ```
2. **원격 `github-actions[bot]` 커밋 충돌 방지:**
   - GitHub Actions 정기 스케줄 커밋으로 인해 `git push origin main`이 거부(`non-fast-forward`)될 경우, **로컬의 최신 수정본을 절대 덮어쓰거나 되돌리지 않는다.**
   - 먼저 로컬 변경 사항을 커밋한 뒤 `git fetch origin main` → `git merge origin/main -s ours -m "Keep local latest changes"` (또는 로컬 우선 병합 `-X ours`) 후 `git push origin main`을 실행한다.
3. **Git 경로 및 계정 정보:**
   - 터미널에서 `git` 명령어를 찾지 못하면 `$env:Path += ";C:\Program Files\Git\cmd"`를 먼저 적용한다.
   - 저장소 작성자: `user.name = "kio197355"`, `user.email = "kio197355@users.noreply.github.com"`.
4. **완료 보고:** 푸시가 완료되면 `git log -n 2` 또는 커밋 해시를 확인해 정상 반영 여부를 함께 보고한다.
