# 지표추적자 (모바일 웹앱 · GitHub + Vercel 배포용)

개인용 아침 시장 지표 대시보드입니다.
보안을 위해 로컬 IP 주소, 네트워크 노출, PC 종료 기능 등은 모두 제거되었으며 GitHub 공개/비공개 저장소 어디에 올려도 안전합니다.

## 배포 방법 (3분)
1. GitHub에 새 저장소(Repository)를 만들고, 이 폴더 안의 파일(`api/`, `public/`, `market_engine.py`, `vercel.json`, `.gitignore`)을 그대로 업로드합니다.
2. [Vercel](https://vercel.com) 로그인 -> **Add New Project** -> 방금 만든 저장소 **Import** -> 별도 설정 없이 **Deploy** 클릭.
3. 배포된 주소(`https://xxx.vercel.app`)를 휴대폰 브라우저(사파리/크롬)로 열고 **[공유 -> 홈 화면에 추가]**를 누르면 로고가 들어간 모바일 앱으로 사용할 수 있습니다.
