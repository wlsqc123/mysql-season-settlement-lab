# 포트폴리오 보충 검증

기존 [99회](trials.csv)는 그대로 유지했다. 아래 5쪽의 결함 주입 1회와 7쪽의 고정 구간 실험 4회는 별도 시행이다. 8쪽은 기존 온라인 DDL 프로젝트의 보관 기록을 다시 집계한 결과다.

## 5쪽 · 총액을 유지한 보상 교환

검증 직전에 203개 길드 중 1위의 보상 100과 203위의 보상 10을 맞바꿨다. 기존 F6은 한 행의 금액을 늘려 총액도 달라진다. F7은 총액과 행 수만 비교하면 발견하기 어려운 오류다.

[Go 작업자](../go/worker.go)는 Python으로 미리 계산한 기대값과 대조해 공개를 거부했다. [검증 코드](../go/main.go)는 두 노드에서 불일치한 행이 정확히 두 개이고 1위가 10, 203위가 100인지 확인했다. [Primary](swap-primary.tsv)와 [Replica](swap-replica.tsv)의 집계표는 같았다. 후보와 결과가 각각 203행, 총액 3,830이었고 정산 상태 REJECTED, 공개 포인터 0, 지급 0건이었다. 공개한 집계표만으로 두 행을 식별할 수는 없다.

## 7쪽 · 일반 쓰기의 COMMIT p95

기존 15회에서는 정산이 빨리 끝나는 조건의 쓰기 수가 적었다. 같은 시간과 요청 수로 맞춰도 MySQL 서버 내부의 COMMIT 문장 시간이 달라지는지 확인했다. 정산 전체를 반복하는 대신 배경 연결 하나가 후보 테이블의 행을 결과 테이블에 INSERT SELECT로 반복 복사했다. 새 순위 계산과 공개 작업은 생략했다.

| 배경 저장 | 일반 쓰기 | Go p95 | MySQL p95 | 예정 시각부터 완료 p95 |
|---|---:|---:|---:|---:|
| [없음](commit-0-0.csv) | 600 | 12.59ms | 11.82ms | 25.51ms |
| [100행 연속](commit-100-0.csv) | 600 | 23.71ms | 23.05ms | 31.82ms |
| [1,000행 연속](commit-1000-0.csv) | 600 | 26.94ms | 26.67ms | 34.53ms |
| [1,000행 후 180ms 대기](commit-1000-180.csv) | 600 | 16.00ms | 15.10ms | 27.41ms |

- MySQL 8.4.13, Docker, Primary와 비동기 GTID Replica, REPEATABLE READ, 버퍼 풀 128 MiB, sync_binlog=1, innodb_flush_log_at_trx_commit=1이다. 각 조건은 새 Compose 프로젝트에서 1회 실행했다. 실행 순서는 배경 없음, 1,000행 연속, 1,000행 대기, 100행 연속이다.
- [부하 생성](../go/probe.go)은 준비 6초 후 같은 60초 동안 12개 작업자에게 초당 50건을 예약했다. 조건별 조회 2,400건과 명시적 쓰기 600건이다. 요청 ID와 길드, 읽기·쓰기 구분을 교차 확인했다. 총 12,000건 중 오류는 없었다. GTID 적용 후 두 노드의 배경 저장 행 수와 일반 쓰기 카운터 합계를 대조했다.
- Go 측정은 UPDATE 반환부터 Commit 및 결과 확인 완료까지다. 서버 측정은 Performance Schema의 events_statements_history_long에서 배경 연결을 제외한 statement/sql/commit의 TIMER_WAIT다. [분석기](../src/check_fixed.py)는 전체 건수와 구간 경계에서 쓰기가 겹치지 않는지 확인하고 시작 순서로 준비·후속 표본을 제외한다. 각 파일은 독립적으로 정렬한 두 분포다. 같은 순번이 같은 요청을 의미하지 않는다. 600개 중 570번째가 p95다.
- [전체 요약](fixed.csv)의 background_commits_including_warmup은 준비 구간을 포함한 배경 커밋 수다. fsync_count와 대기 횟수는 측정 중 약 1초 간격의 첫 표본과 끝 표본 차이다. peak는 표본 최댓값이다. sampled_gtid_differences는 순차 조회한 GTID 문자열이 다른 표본 수다. 이를 복제 지연 시간으로 환산하지 않았다.
- redo_misc_s_full과 binlog_misc_s_full은 준비 및 종료까지 포함한 전역 파일 통계 SUM_TIMER_MISC의 누적 증가분을 초로 표시했다. 여러 스레드의 대기가 섞여 있다. fsync 전용 시간이나 단일 COMMIT에 귀속되는 시간으로 해석할 수 없다.

1,000행 연속 조건에서는 서버의 COMMIT p95도 기준보다 높았다. 간격을 두면 배경 처리량도 줄어든다. 각 1회이고 계측 비용과 저장량을 분리하지 못했으므로 특정 동기화 작업을 직접 원인으로 확정하거나 180ms를 권장값으로 제시하지 않는다.

## 8쪽 · 별도 온라인 DDL 실험

[Limit 연산 완료 시간 60개](ddl-limit.csv)는 MySQL 8.4.13의 합성 지급 이력 10만 행에서 준비 조회 후 각 10번씩 세 회차 측정했다. 변경 전후를 각각 합친 중앙값은 106.000ms와 1.315ms다. EXPLAIN ANALYZE의 최상위 Limit 연산에서 마지막 행이 반환된 시점을 사용했다.

```sql
SELECT ledger_id, delta FROM payout_ledger
WHERE account_id = 10000 AND created_at >= '2026-01-01 02:00:00'
ORDER BY created_at DESC, ledger_id DESC LIMIT 20;

ALTER TABLE payout_ledger
  ADD INDEX idx_payout_ledger_account_created (account_id, created_at, ledger_id),
  ALGORITHM=INPLACE, LOCK=NONE;
```

| 회차 | 적용 전 중앙값 | 적용 후 중앙값 | DDL 대기 중 지급 p95 | 취소 요청 후 지급 완료 |
|---|---:|---:|---:|---:|
| 1 | 98.050ms | 1.205ms | 12,118.755ms | 709.257ms |
| 2 | 109.000ms | 1.760ms | 11,511.387ms | 675.015ms |
| 3 | 112.500ms | 1.150ms | 11,371.413ms | 806.211ms |

변경 전 계획은 account_id 인덱스에서 10만 행을 읽고 조건에 맞는 92,800행을 정렬 단계로 보냈다. 변경 후에는 복합 인덱스를 역방향으로 읽고 20행에서 멈췄다. 지급 12건이 대기한 세 회차 모두 metadata_locks에서 기존 거래의 SHARED_READ가 GRANTED, DDL의 EXCLUSIVE와 각 지급 세션의 SHARED_READ가 PENDING이었다. DDL만 취소하자 기존 거래의 잠금은 유지됐고 12건 모두 완료됐다. 12건의 p95는 이 실험의 올림 방식에서 최댓값과 같다. 조회 시간과 지급 지연은 별도 지표다.

## 확인 명령

저장소 루트에서 실행한다. Docker가 없으면 첫 두 명령으로 기존 결과와 보충 CSV를 검사할 수 있다. 마지막 두 명령은 실험용 MySQL 두 대를 매회 생성하고 해당 프로젝트만 정리한다. Docker Compose, PowerShell 7, Go, Python 3.11 이상이 필요하다. mysql:8.4 이미지의 패치 버전이 달라지면 보충 분석기의 환경 일치 검사에서 중단한다.

```powershell
python src/check_results.py
python src/check_supplement.py
./run.ps1 -Stage Swap -AllowLabFaults
./run.ps1 -Stage Fixed
```

Fixed의 원본은 실행 폴더에 남는다. 각 하위 폴더의 commit-order.csv를 조건명별로 구분해 수록했다. 서버 이력이나 구간 경계 검증이 실패하면 해당 회차를 비교에 사용하지 않는다. 별도 DDL 프로젝트의 실행 코드는 이 저장소에 포함하지 않았다.
