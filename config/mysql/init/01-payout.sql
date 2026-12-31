USE ops_lab;

CREATE TABLE accounts (
    account_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    balance BIGINT NOT NULL,
    updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6)
) ENGINE=InnoDB;

CREATE TABLE payout_requests (
    request_id VARBINARY(64) NOT NULL PRIMARY KEY,
    account_id BIGINT UNSIGNED NOT NULL,
    amount BIGINT NOT NULL CHECK (amount > 0),
    status ENUM('APPLIED') NOT NULL DEFAULT 'APPLIED',
    FOREIGN KEY (account_id) REFERENCES accounts (account_id)
) ENGINE=InnoDB;

CREATE TABLE payout_ledger (
    ledger_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    request_id VARBINARY(64) NOT NULL UNIQUE,
    account_id BIGINT UNSIGNED NOT NULL,
    delta BIGINT NOT NULL CHECK (delta > 0),
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    FOREIGN KEY (request_id) REFERENCES payout_requests (request_id),
    FOREIGN KEY (account_id) REFERENCES accounts (account_id)
) ENGINE=InnoDB;

DELIMITER //

-- Call as a standalone operation. This procedure owns the transaction.
CREATE PROCEDURE apply_payout(
    IN p_request_id VARBINARY(64),
    IN p_account_id BIGINT UNSIGNED,
    IN p_amount BIGINT,
    OUT p_result VARCHAR(16)
)
SQL SECURITY INVOKER
BEGIN
    DECLARE current_balance BIGINT;
    DECLARE existing_account_id BIGINT UNSIGNED;
    DECLARE existing_amount BIGINT;
    DECLARE duplicate_request BOOLEAN DEFAULT FALSE;
    DECLARE EXIT HANDLER FOR SQLEXCEPTION
    BEGIN
        ROLLBACK;
        RESIGNAL;
    END;

    START TRANSACTION;

    IF p_request_id IS NULL OR OCTET_LENGTH(p_request_id) = 0
        OR p_amount IS NULL OR p_amount <= 0 THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Invalid payout request';
    END IF;

    -- Acquire the account lock before the request FK takes a shared lock.
    SELECT balance INTO current_balance
    FROM accounts WHERE account_id = p_account_id FOR UPDATE;

    IF current_balance IS NULL THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Account does not exist';
    END IF;

    BEGIN
        DECLARE CONTINUE HANDLER FOR 1062 SET duplicate_request = TRUE;
        INSERT INTO payout_requests (request_id, account_id, amount)
        VALUES (p_request_id, p_account_id, p_amount);
    END;

    IF duplicate_request THEN
        SELECT account_id, amount INTO existing_account_id, existing_amount
        FROM payout_requests WHERE request_id = p_request_id FOR SHARE;

        IF existing_account_id <> p_account_id OR existing_amount <> p_amount THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Request ID already used with different payout details';
        END IF;

        SET p_result = 'REPLAYED';
    ELSE
        UPDATE accounts SET balance = balance + p_amount WHERE account_id = p_account_id;

        INSERT INTO payout_ledger (request_id, account_id, delta)
        VALUES (p_request_id, p_account_id, p_amount);

        SET p_result = 'APPLIED';
    END IF;

    COMMIT;
END//

DELIMITER ;
