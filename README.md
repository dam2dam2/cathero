# 뽀시뽀시 격전지 막타 분배 계산기

Cloudflare Workers Static Assets와 D1을 사용하는 길드 계산기입니다. 길드원 수에 고정 제한이 없으며, 이름·프로필 점수·격전지 전용 격추 수를 추가하거나 삭제할 수 있습니다.

## 로컬 실행

```sh
npm install
npm run dev
```

## Cloudflare 배포

1. Cloudflare 계정에 로그인합니다.

```sh
npx wrangler login
```

2. D1 데이터베이스를 `cathero-bbo` 이름으로 만듭니다. 이미 이 데이터베이스가 있다면 새로 만들지 말고, 그 데이터베이스의 ID를 `wrangler.toml`의 `database_id`에 입력합니다. D1 바인딩 이름은 Worker 코드에서 사용하는 `DB`와 같아야 합니다.

```sh
npx wrangler d1 create cathero-bbo
```

3. 테이블을 원격 데이터베이스에 만듭니다.

```sh
npx wrangler d1 execute cathero-bbo --remote --file=./schema.sql
```

4. 길드원 정보를 저장할 관리자 키를 설정합니다. 명령 실행 후 터미널에서 충분히 긴 임의의 값을 입력합니다. 사이트에서 `길드원 정보 저장`을 처음 누르면 브라우저 대화상자가 표시됩니다. 같은 키를 입력해야 공용 저장소를 수정할 수 있습니다.

```sh
npx wrangler secret put ADMIN_TOKEN
```

5. 배포합니다.

```sh
npm run deploy
```

배포가 끝나면 Wrangler가 출력한 `workers.dev` 주소로 접속합니다. `길드원 정보 저장`을 누르면 구성원 목록과 서버 추가점수가 D1에 저장되어 사이트 방문자에게 공유됩니다. D1 연결이 끊긴 경우에는 현재 브라우저의 로컬 저장소에 저장됩니다.

`npm run dev`는 로컬 테스트용 키 `local-dev-key`를 사용합니다. 입력한 키는 현재 탭 세션에서만 기억되며, 배포 환경에서는 Cloudflare Secret으로 설정한 관리자 키를 입력해야 합니다.

## 관리자 포털 배포

관리 포털은 별도 Worker로 배포되며 목표 주소는 `https://cathero-bbo-manage.dami3db0.workers.dev`입니다. `manage/wrangler.toml`은 기존 `cathero-bbo` D1을 같은 `DB` 바인딩으로 사용합니다.

1. 먼저 `src/worker.js`의 기본 명단 fallback이 포함된 길드 Worker를 `npm run deploy`로 배포합니다. 이 공개 API를 관리자 포털이 이름별 격추 동기화에 사용합니다.

2. D1 Console에서 `schema.sql` 전체를 실행해 관리자 설정·날짜 기록 테이블을 추가합니다. 기존 길드 데이터 테이블은 삭제하지 않습니다.

```sh
npx wrangler d1 execute cathero-bbo --remote --file=./schema.sql
```

3. Cloudflare 대시보드에서 **Workers & Pages → Create application → Connect to Git**으로 같은 저장소를 연결합니다. Worker 이름은 `cathero-bbo-manage`로 지정하고 Build command에 `npx wrangler deploy --config manage/wrangler.toml`을 입력합니다. 저장소 루트 기준으로 빌드합니다.

4. 새 Worker의 **Settings → Variables and Secrets**에서 Secret `ADMIN_TOKEN`을 추가합니다. 길드 Worker의 관리자 키와 같은 값을 넣으면 두 사이트에서 한 키로 저장 권한을 관리할 수 있습니다.

5. 배포 후 Worker의 `workers.dev` 주소를 확인합니다. 계정의 workers.dev 하위 도메인이 `dami3db0`이면 요청한 `cathero-bbo-manage.dami3db0.workers.dev` 주소가 됩니다.

로컬 확인은 먼저 Manager 설정용 로컬 D1에 스키마를 적용한 뒤 `npm run dev:manage`를 실행합니다. 배포는 `npm run deploy:manage`를 사용합니다.

```sh
npx wrangler d1 execute cathero-bbo --config manage/wrangler.toml --local --file=./schema.sql
npm run dev:manage
```

전략 페이지의 격추 가져오기는 `cathero-bbo` 공개 API에서 이름별 `battleBonus`를 읽어 `프로필 격추`에 반영합니다. 두 Worker가 같은 원격 D1을 공유하므로 D1의 현재 `database_id`를 유지해야 합니다.

관리 포털의 저장 데이터는 `manager_config`와 `manager_snapshots`에 저장됩니다. 스키마를 아직 적용하지 않은 경우 API에서 저장소 오류가 표시됩니다.

## 계산 방식

- 개인 가중치: `100 + 프로필 점수 + 격전지 전용 격추 + 서버 격추 추가점수`
- 공격 비율: `개인 가중치 / 참여자 가중치 합계 × 안전계수`
- 총 DPS: 참여자별 `1000 + (프로필 점수 + 전용 격추 + 서버 추가점수) × 10`의 합
- 공격 시간: 선택한 보스 HP를 총 DPS로 나눈 값

보스 HP는 바나냥 500,000, 루나 450,000, 루니 400,000, 루이 350,000으로 적용했습니다.