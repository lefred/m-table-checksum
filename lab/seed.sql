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

-- Portable (MySQL 8 / MariaDB) test data.
CREATE DATABASE IF NOT EXISTS test;
USE test;

CREATE TABLE digits (i INT PRIMARY KEY);
INSERT INTO digits VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9);

-- many column types, nullable columns
CREATE TABLE t1 (
  id  INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  k   INT NOT NULL,
  c   VARCHAR(120) NOT NULL,
  pad CHAR(60) NOT NULL,
  ts  TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  d   DECIMAL(12,4) NOT NULL,
  f   DOUBLE NOT NULL,
  j   JSON,
  b   VARBINARY(64) NULL,
  n   INT NULL,
  KEY (k)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO t1 (id, k, c, pad, d, f, j, b, n)
SELECT 1 + a.i + 10*b.i + 100*c.i + 1000*d.i + 10000*e.i AS id,
       FLOOR(RAND(1)*100000),
       CONCAT('row-', a.i, b.i, c.i, d.i, e.i, ' é ü 漢'),
       REPEAT(CHAR(65 + a.i), 60),
       (a.i * 1000 + b.i) / 7,
       (c.i + 1) / 3,
       JSON_OBJECT('a', a.i, 'b', CONCAT('x', b.i)),
       IF((a.i + b.i) % 2 = 0, NULL, UNHEX(MD5(a.i * 7 + e.i))),
       (a.i + 10*b.i) % 7
FROM digits a, digits b, digits c, digits d, digits e;

-- composite primary key with a string part
CREATE TABLE t2 (
  a INT NOT NULL,
  b VARCHAR(32) NOT NULL,
  v TEXT,
  PRIMARY KEY (a, b)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO t2
SELECT x.i + 10*y.i + 100*z.i, CONCAT('b-', w.i), REPEAT('v', w.i)
FROM digits x, digits y, digits z, digits w;

-- no key at all: one chunk, no drill-down
CREATE TABLE t3 (x INT, y VARCHAR(10)) ENGINE=InnoDB;
INSERT INTO t3 SELECT a.i + 10*b.i, 'y' FROM digits a, digits b;

DELIMITER //
CREATE PROCEDURE gen_load(IN n INT)
BEGIN
  DECLARE i INT DEFAULT 0;
  DECLARE r INT;
  WHILE i < n DO
    -- RAND() is computed once into r: a WHERE id = <rand expr> would scan the table
    SET r = 50000 + FLOOR(RAND() * 50000);
    UPDATE t1 SET k = k + 1, ts = NOW(6), j = JSON_SET(j, '$.u', i) WHERE id = r;
    INSERT INTO t1 (k, c, pad, d, f, j, b, n)
      VALUES (i, CONCAT('new-', i), 'p', i / 3, i / 7, JSON_OBJECT('i', i), NULL, i % 5);
    SET r = 60000 + FLOOR(RAND() * 40000);
    DELETE FROM t1 WHERE id = r;
    SET r = 100 + FLOOR(RAND() * 900);
    REPLACE INTO t2 VALUES (r, CONCAT('b-', r % 10), CONCAT('load ', i));
    IF @throttle > 0 THEN DO SLEEP(@throttle); END IF;  -- lab/lab.sh THROTTLE=seconds
    SET i = i + 1;
  END WHILE;
END//
DELIMITER ;
