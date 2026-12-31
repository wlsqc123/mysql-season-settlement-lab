# MySQL 시즌 정산 실험

**100건씩 커밋하는 정산 작업이 중간에 끊기면 어디서 다시 시작해야 할까?** Go 작업자를 커밋 전후에 강제 종료하고, 재시작 후 MySQL Primary와 Replica에서 순위·보상·지급 원장·잔액을 대조한다.

## MySQL 8.4.13 실측

203건 중 두 번째 구간의 커밋 직전에는 100행이 남아 103행을 추가했다. 커밋 직후에는 200행이 남아 3행만 추가했다. 첫 지급 직후 중단한 경우에는 같은 요청 키로 재시도해 중복 지급을 막았다. DB 서버 장애와 외부 우편 전달은 시험 범위에서 제외했다.

10만 건 첫 비교에서 100건 단위와 1,000건 단위의 공개 시간은 각각 23.36초와 4.44초였다. 정산 중 일반 쓰기 p95는 32.4ms와 37.7ms였다. 조건별 5회 반복 계획 중 1~2회만 측정한 중간 결과다. 성능 시험은 지급 단계 전에 종료한다.

[장애 시험 18회](results/faults.csv) · [진단 및 성능 시험 9회](results/mysql.csv) · [요청별 지연 분포 요약](results/latency.csv) · [격리 수준 및 잠금 관측](results/visibility-locks.jsonl)

저장소 루트에서 실행한다. Windows에서 PowerShell 7, Go 1.20 이상, Python 3.10 이상을 사용한다. MySQL 경로는 Linux 컨테이너용 Docker Compose와 mysql:8.4 이미지가 필요하다. 빌드에 필요한 Go MySQL 드라이버 v1.7.1 소스와 라이선스를 go/vendor에 포함했다.

## 실행 순서

```powershell
Set-Location mysql-season-settlement-lab
./run.ps1 -Stage SelfTest
./run.ps1 -Stage Smoke -AllowLabFaults
./run.ps1 -Stage Boundary
./run.ps1 -Stage Faults -AllowLabFaults
./run.ps1 -Stage Diagnose -Guilds 100000
./run.ps1 -Stage Matrix -Guilds 100000 -Repeats 5 -Rps 50
```

기본 엔진은 MySQL이다. 매 시행마다 프로젝트 이름을 새로 만들고 볼륨 이름을 검사한 뒤 Primary와 Replica를 시작한다. 기존 지급·복제 검사가 통과해야 실험을 시작한다. 127.0.0.1 임시 포트를 사용하고 새 프로젝트의 컨테이너와 데이터 볼륨은 종료 시 정리한다. 외부 운영 DB 접속 설정은 받지 않는다. 실행 중단 시 남은 프로젝트는 해당 GUID와 볼륨을 확인한다. 다른 프로젝트에서 일괄 정리 명령을 실행하지 않는다.

- Smoke는 정상과 F2, Boundary는 0·1·99·100·101·203·1,003건, Faults는 203건에서 F1~F6 각 3회다. 결함 주입은 별도 플래그가 있어야 허용한다.
- Diagnose는 1초 간격 상태 및 복제 GTID, 실행 계획과 인덱스 추가 비교, 세 격리 조건의 읽기 가시성, 레코드·갭 잠금 시험을 수집한다. 120초 이상이 추가된다. samples.jsonl의 두 서버 값은 순차 측정이므로 동시 스냅샷으로 해석하지 않는다.
- Matrix는 A 후보 직접 공개, B 후보를 한 거래로 복사, C는 10·100·1,000·10,000건씩 복사한다. 준비 60초, 기준 60초, 정산, 후속 30초다. 실패 시 중단하며 해당 실행의 verdict.json을 먼저 확인한다. 50 RPS는 시험 입력값이다. 용량 보정 및 확정 기준은 설계서에 따른다.
- DB 단위는 한 번의 시험과 고정된 입력이다. 실행 중 입력 변경, 여러 정산 리더, 외부 우편 서비스의 실제 전달, MySQL 서버 전원 장애는 재현하지 않는다.

## Docker 없이 로직 점검

```powershell
./run.ps1 -Stage Smoke -Engine sqlite -AllowLabFaults -Folder evidence/local-new
python src/negative.py evidence/local-new/normal
./run.ps1 -Stage Faults -Engine sqlite -AllowLabFaults
./run.ps1 -Stage Boundary -Engine sqlite
bin/settlelab.exe run -engine sqlite -out evidence/new100 -path C -b 100 -n 100000 -rps 50 -base 2 -tail 1 -pause 0
bin/settlelab.exe verify evidence/new100
```

경로는 매번 새 이름을 쓴다. verify는 manifest에 저장한 경로 문자열과 일치해야 한다. -pause 5는 누적 1,000행 경계를 넘긴 커밋 뒤 다음 구간 전에 5ms 대기한다. 실험용 보조 옵션이며 기본 0이다. SQLite는 연결마다 Python 프로세스 하나를 두고 표준 입출력으로 SQL을 전달한다. 로컬 지급은 별도 트랜잭션으로 모사한다. 종료 상태 LOCAL_ONLY는 MySQL 합격 판정에 사용하지 않는다.

## 코드와 판정

| 파일 | 역할 |
|---|---|
| go/main.go | 실행 관리, 작업자 강제 종료, 복구 직전 독립 조회, 복제 대기와 재검증 |
| go/worker.go | 후보 생성, 구간 단위 저장, 검증 후 공개, 요청 키 재사용 |
| go/data.go, src/seed.py | 고정 입력, Python 순위 기준값, 지급 원장·잔액 대조 |
| go/load.go | 고정 도착률, 100건마다 조회 80·갱신 20, 큐 대기 포함 2초 제한 |
| go/observe.go, go/probes.go, sql/ | MySQL 지표와 격리 수준별 별도 시험 |
| src/report.py | 원시 요청의 백분위 재계산 및 저장된 SQLite 데이터 전수 검사 |
| src/negative.py | 정상 DB 복사본 5종 변조 후 Go 검증기 실패 사유 확인 |

공개 전 검증이 실패하면 지급을 진행하지 않는다. F6은 정확히 한 행의 금액을 바꾼 뒤 거절을 기대한다. 일반 요청은 이전 시즌을 조회하고 독립 활동 카운터를 갱신한다. 요청별 예정·전송·시작·연결 획득·종료 시각은 requests.csv에 남긴다. 보고서 지연은 예정 시각부터 성공한 요청이 끝날 때까지이며 오류 수를 별도 표시한다. F5의 복구 시간에는 남은 지급 완료까지 포함한다.

전체 원본이 있는 실행 폴더는 python src/report.py evidence/faults 형식으로 재검사한다. 요약 파일을 다시 만들 때 감사 예외와 실험 실패를 구분한다. 감사 예외가 없어도 summary.csv의 FAIL은 실패다.
