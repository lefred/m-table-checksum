-- m-table-checksum
-- Copyright (C) 2026 Frédéric Descamps - lefred
--
-- This program is free software; you can redistribute it and/or modify
-- it under the terms of the GNU General Public License as published by
-- the Free Software Foundation; version 2 of the License.
--
-- This program is distributed in the hope that it will be useful,
-- but WITHOUT ANY WARRANTY; without even the implied warranty of
-- MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
-- GNU General Public License for more details.
--
-- You should have received a copy of the GNU General Public License
-- along with this program; if not, write to the Free Software
-- Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA 02110-1301 USA.

-- MariaDB only: data and load for extra GTID domains (1 and 2).
-- Each domain writes its own table: with parallel replication, domains are
-- applied independently on the replicas, so they must not touch the same rows.
USE test;

CREATE TABLE dom1 (id INT PRIMARY KEY AUTO_INCREMENT, k INT NOT NULL, v VARCHAR(64)) ENGINE=InnoDB;
CREATE TABLE dom2 LIKE dom1;
INSERT INTO dom1 (id, k, v)
  SELECT 1 + a.i + 10*b.i + 100*c.i + 1000*d.i, a.i, CONCAT('d1-', a.i, b.i, c.i, d.i)
  FROM digits a, digits b, digits c, digits d;
INSERT INTO dom2 SELECT id, k, REPLACE(v, 'd1', 'd2') FROM dom1;

DELIMITER //
-- Writes into dom<gtid_domain_id>. Rows below id 1000 are left alone for `drift`.
-- gaps > 0: every `gaps` transactions jump gtid_seq_no forward (allowed with
-- gtid_strict_mode=ON), which leaves holes in the domain's sequence.
CREATE PROCEDURE dom_load(IN n INT, IN gaps INT)
BEGIN
  DECLARE i INT DEFAULT 0;
  DECLARE r INT;
  WHILE i < n DO
    IF gaps > 0 AND i > 0 AND i MOD gaps = 0 THEN
      -- jump 1000 past this session's last GTID: a hole in the sequence
      SET SESSION gtid_seq_no = CAST(SUBSTRING_INDEX(@@SESSION.last_gtid, '-', -1) AS UNSIGNED) + 1000;
    END IF;
    SET r = 1000 + FLOOR(RAND() * 9000);
    IF @@SESSION.gtid_domain_id = 1 THEN
      UPDATE dom1 SET k = k + 1, v = CONCAT('u', i) WHERE id = r;
      INSERT INTO dom1 (k, v) VALUES (i, 'new');
    ELSE
      UPDATE dom2 SET k = k + 1, v = CONCAT('u', i) WHERE id = r;
      INSERT INTO dom2 (k, v) VALUES (i, 'new');
    END IF;
    IF @throttle > 0 THEN DO SLEEP(@throttle); END IF;  -- lab/lab.sh THROTTLE=seconds
    SET i = i + 1;
  END WHILE;
END//

-- gtid_strict_mode=OFF only: every 20 transactions, log one in domain 1 with a
-- LOWER seq_no than the domain's current one, i.e. out of order. A server_id
-- unique to this call keeps every injected GTID unique (a duplicate GTID would
-- break replicas reconnecting from it).
CREATE PROCEDURE ooo_load(IN n INT)
BEGIN
  DECLARE i INT DEFAULT 0;
  DECLARE sid INT DEFAULT 100 + (UNIX_TIMESTAMP() MOD 1000000);
  DECLARE r INT;
  WHILE i < n DO
    IF i MOD 20 = 0 THEN
      SET SESSION server_id = sid;
      SET SESSION gtid_seq_no = 1 + i DIV 20;
      INSERT INTO dom1 (k, v) VALUES (-i, 'out-of-order');
      SET SESSION server_id = @@GLOBAL.server_id;
    END IF;
    SET r = 1000 + FLOOR(RAND() * 9000);  -- never RAND() in the WHERE: full scan
    UPDATE dom1 SET k = k + 1 WHERE id = r;
    IF @throttle > 0 THEN DO SLEEP(@throttle); END IF;  -- lab/lab.sh THROTTLE=seconds
    SET i = i + 1;
  END WHILE;
END//
-- gtid_strict_mode=OFF, with GAPS=1: same server_id, out-of-order seq_no.
-- The domain 2 writer jumps 1000 seq_nos every 50 transactions, so
-- (current - 600) is always inside an unused hole: logging a transaction
-- there goes backwards in the domain without ever duplicating a GTID.
CREATE PROCEDURE hole_load(IN n INT)
BEGIN
  DECLARE i INT DEFAULT 0;
  DECLARE cur, v, last BIGINT DEFAULT 0;
  WHILE i < n DO
    SET cur = CAST(SUBSTRING_INDEX(SUBSTRING_INDEX(SUBSTRING_INDEX(
                CONCAT(',', @@GLOBAL.gtid_binlog_pos), ',2-', -1), ',', 1), '-', -1) AS UNSIGNED);
    SET v = cur - 600;
    IF v > last + 1 AND v > 0 THEN
      SET SESSION gtid_seq_no = v;
      INSERT INTO dom2 (k, v) VALUES (-i, 'hole');
      SET last = v;
    END IF;
    DO SLEEP(0.01);
    SET i = i + 1;
  END WHILE;
END//
DELIMITER ;
