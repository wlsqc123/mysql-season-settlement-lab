-- A fresh account and request IDs keep repeated runs independent.
INSERT INTO accounts (balance) VALUES (1000);
SET @account_id = LAST_INSERT_ID();
SET @request_id = UUID();
SET @rollback_id = UUID();

SELECT 'initial', balance FROM accounts WHERE account_id = @account_id;

CALL apply_payout(@request_id, @account_id, 100, @result);
SELECT 'first', @result, balance FROM accounts WHERE account_id = @account_id;

CALL apply_payout(@request_id, @account_id, 100, @result);
SELECT 'retry', @result, balance FROM accounts WHERE account_id = @account_id;

START TRANSACTION;
INSERT INTO payout_requests (request_id, account_id, amount)
VALUES (@rollback_id, @account_id, 200);
UPDATE accounts SET balance = balance + 200 WHERE account_id = @account_id;
SELECT 'before_rollback', balance FROM accounts WHERE account_id = @account_id;
ROLLBACK;

SELECT 'after_rollback', balance FROM accounts WHERE account_id = @account_id;
SELECT 'rolled_back_request_count', COUNT(*) FROM payout_requests WHERE request_id = @rollback_id;
SELECT 'committed_request_count', COUNT(*) FROM payout_requests WHERE request_id = @request_id;
SELECT 'ledger_count_and_delta', COUNT(*), SUM(delta) FROM payout_ledger WHERE account_id = @account_id;
SELECT 'balance_matches_ledger', a.balance - 1000 = SUM(l.delta)
FROM accounts AS a JOIN payout_ledger AS l ON l.account_id = a.account_id
WHERE a.account_id = @account_id GROUP BY a.account_id;
