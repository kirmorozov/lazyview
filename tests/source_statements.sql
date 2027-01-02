-- in full: 20 views, every kind of statement
CREATE TABLE regions (id INT PRIMARY KEY, name VARCHAR(50))
CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50), region_id INT, FOREIGN KEY (region_id) REFERENCES regions (id) ON DELETE SET NULL)
CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, status VARCHAR(20), total DECIMAL(10,2), note TEXT)
CREATE TABLE fl (id INT PRIMARY KEY, oid INT, kind INT, w INT)
CREATE TABLE ki (id INT PRIMARY KEY, grp INT, w INT)
CREATE TABLE items (id INT PRIMARY KEY, kind_id INT, owner_id INT)
CREATE TABLE item_links (child_id INT NOT NULL, parent_id INT NOT NULL, PRIMARY KEY (child_id, parent_id))
CREATE TABLE item_values (item_id INT NOT NULL, key_id INT NOT NULL, val VARCHAR(20), PRIMARY KEY (item_id, key_id), FOREIGN KEY (item_id) REFERENCES items (id) ON DELETE CASCADE)
CREATE TABLE gen_t (id INT PRIMARY KEY, a INT, s VARCHAR(20) CHARACTER SET latin1 COLLATE latin1_bin, v SMALLINT GENERATED ALWAYS AS (a * 2) VIRTUAL, st INT GENERATED ALWAYS AS (a % 10) STORED)
CREATE VIEW v AS SELECT id, status FROM orders WHERE total > 10
-- = Spj build=9272e4b0966b2eea refresh=13f7323ef30a10c0 chunk-units=ae118fb4fbbe8b4c units=9057fe2af1de8758
-- > build: SELECT id, status FROM orders WHERE total > 10
-- > refresh: SELECT id, status FROM orders WHERE (total > 10) AND ((`orders`.`id`) IN (?)) [Int(0)]
-- > chunk-units: SELECT DISTINCT `orders`.`id` FROM orders WHERE (total > 10) AND ((`orders`.`id`) IN (?)) ORDER BY `orders`.`id` [Int(0)]
-- > refresh: SELECT id, status FROM orders WHERE (total > 10) AND (((`orders`.`id`) IN (?,?,?) OR ((`orders`.`id`) IS NULL) OR ((`orders`.`id`) <=> ?))) [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > chunk-units: SELECT DISTINCT `orders`.`id` FROM orders WHERE (total > 10) AND (((`orders`.`id`) IN (?,?,?) OR ((`orders`.`id`) IS NULL) OR ((`orders`.`id`) <=> ?))) ORDER BY `orders`.`id` [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > refresh: SELECT id, status FROM orders WHERE (total > 10) AND (((`orders`.`id`) BETWEEN 1 AND 5 OR (`orders`.`id`) IN (9))) []
-- > chunk-units: SELECT DISTINCT `orders`.`id` FROM orders WHERE (total > 10) AND (((`orders`.`id`) BETWEEN 1 AND 5 OR (`orders`.`id`) IN (9))) ORDER BY `orders`.`id` []
-- > units: SELECT DISTINCT `orders`.`id` FROM orders WHERE total > 10 ORDER BY `orders`.`id`
-- > build: SELECT UNIX_TIMESTAMP(id) AS `_lv_ts0`, UNIX_TIMESTAMP(status) AS `_lv_ts1`, id, status FROM orders WHERE total > 10
-- > refresh: SELECT UNIX_TIMESTAMP(id) AS `_lv_ts0`, UNIX_TIMESTAMP(status) AS `_lv_ts1`, id, status FROM orders WHERE (total > 10) AND ((`orders`.`id`) IN (?)) [Int(0)]
-- > chunk-units: SELECT DISTINCT UNIX_TIMESTAMP(id) FROM orders WHERE (total > 10) AND ((`orders`.`id`) IN (?)) ORDER BY UNIX_TIMESTAMP(id) [Int(0)]
-- > units: SELECT DISTINCT UNIX_TIMESTAMP(id) FROM orders WHERE total > 10 ORDER BY UNIX_TIMESTAMP(id)
-- > units: SELECT DISTINCT CAST(`orders`.`id` AS CHAR) FROM orders WHERE total > 10 ORDER BY CAST(`orders`.`id` AS CHAR)
CREATE VIEW v AS SELECT o.id, c.name, r.name AS region FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id
-- = Spj build=2f9b98994a8d7d40 refresh=a2593bcf9d18718b chunk-units=9c1c70e0f5d72b20 units=dcb0b3889ed87843 keys=06ec61dce44e72c3 hop=3fb7745880fdcd77
-- > build: SELECT o.id, c.name, r.name AS region, `c`.`id` AS `_lv_a1_pk0`, `r`.`id` AS `_lv_a2_pk0` FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id
-- > refresh: SELECT o.id, c.name, r.name AS region, `c`.`id` AS `_lv_a1_pk0`, `r`.`id` AS `_lv_a2_pk0` FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id WHERE (`o`.`id`) IN (?) [Int(0)]
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id WHERE (`o`.`id`) IN (?) ORDER BY `o`.`id` [Int(0)]
-- > refresh: SELECT o.id, c.name, r.name AS region, `c`.`id` AS `_lv_a1_pk0`, `r`.`id` AS `_lv_a2_pk0` FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id WHERE ((`o`.`id`) IN (?,?,?) OR ((`o`.`id`) IS NULL) OR ((`o`.`id`) <=> ?)) [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id WHERE ((`o`.`id`) IN (?,?,?) OR ((`o`.`id`) IS NULL) OR ((`o`.`id`) <=> ?)) ORDER BY `o`.`id` [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > refresh: SELECT o.id, c.name, r.name AS region, `c`.`id` AS `_lv_a1_pk0`, `r`.`id` AS `_lv_a2_pk0` FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id WHERE ((`o`.`id`) BETWEEN 1 AND 5 OR (`o`.`id`) IN (9)) []
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id WHERE ((`o`.`id`) BETWEEN 1 AND 5 OR (`o`.`id`) IN (9)) ORDER BY `o`.`id` []
-- > units: SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id ORDER BY `o`.`id`
-- > refresh: SELECT o.id, c.name, r.name AS region, `c`.`id` AS `_lv_a1_pk0`, `r`.`id` AS `_lv_a2_pk0` FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id WHERE ((`o`.`id`) IN (?,?) OR ((`o`.`id`) IS NULL) OR ((`o`.`id`) BETWEEN ? - INTERVAL 1 HOUR AND ? + INTERVAL 1 HOUR AND CAST((`o`.`id`) AS DATETIME(6)) = ?) OR ((`o`.`id`) <=> ?)) [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id WHERE ((`o`.`id`) IN (?,?) OR ((`o`.`id`) IS NULL) OR ((`o`.`id`) BETWEEN ? - INTERVAL 1 HOUR AND ? + INTERVAL 1 HOUR AND CAST((`o`.`id`) AS DATETIME(6)) = ?) OR ((`o`.`id`) <=> ?)) ORDER BY `o`.`id` [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > units: SELECT DISTINCT CAST(`o`.`id` AS CHAR) FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id ORDER BY CAST(`o`.`id` AS CHAR)
-- > keys: SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id WHERE (`c`.`id`) IN (?) [Int(0)]
-- > keys: SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id WHERE ((`c`.`id`) IN (?,?,?) OR ((`c`.`id`) IS NULL) OR ((`c`.`id`) <=> ?)) [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > keys: SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id WHERE ((`c`.`id`) BETWEEN 1 AND 5 OR (`c`.`id`) IN (9)) []
-- > keys: SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id WHERE (`r`.`id`) IN (?) [Int(0)]
-- > hop: SELECT DISTINCT `o`.`customer_id`, `o`.`id` FROM `db`.`orders` AS `o` WHERE true AND (`o`.`customer_id`) IN (0,1) []
-- > hop: SELECT 0 AS `__lnk`, `t0`.* FROM (SELECT DISTINCT `o`.`customer_id`, `o`.`id` FROM `db`.`orders` AS `o` WHERE true AND ((`o`.`customer_id`) IN (?))) AS `t0` UNION ALL SELECT 1 AS `__lnk`, `t1`.* FROM (SELECT DISTINCT `o`.`customer_id`, `o`.`id` FROM `db`.`orders` AS `o` WHERE true AND ((`o`.`customer_id`) IN (?))) AS `t1` [Bytes("0"), Bytes("1")]
-- > hop: SELECT DISTINCT `c`.`region_id`, `o`.`id` FROM `db`.`orders` AS `o`, `db`.`customers` AS `c` WHERE `c`.`id` = `o`.`customer_id` AND (`c`.`region_id`) IN (0,1) []
-- > hop: SELECT 0 AS `__lnk`, `t0`.* FROM (SELECT DISTINCT `c`.`region_id`, `o`.`id` FROM `db`.`orders` AS `o`, `db`.`customers` AS `c` WHERE `c`.`id` = `o`.`customer_id` AND ((`c`.`region_id`) IN (?))) AS `t0` UNION ALL SELECT 1 AS `__lnk`, `t1`.* FROM (SELECT DISTINCT `c`.`region_id`, `o`.`id` FROM `db`.`orders` AS `o`, `db`.`customers` AS `c` WHERE `c`.`id` = `o`.`customer_id` AND ((`c`.`region_id`) IN (?))) AS `t1` [Bytes("0"), Bytes("1")]
CREATE VIEW v AS SELECT customer_id, COUNT( * ), MAX( IFNULL(total,0) ) FROM orders GROUP BY customer_id HAVING COUNT(*) > 1
-- = Grouped build=963ff94d3ec46599 refresh=b52189d9457c3907 chunk-units=3f190e28cb38d70f units=7178a9a0244ea062
-- > build: SELECT customer_id, COUNT( * ), MAX( IFNULL(total,0) ) FROM orders GROUP BY customer_id HAVING COUNT(*) > 1
-- > refresh: SELECT customer_id, COUNT( * ), MAX( IFNULL(total,0) ) FROM orders WHERE (customer_id) IN (?) GROUP BY customer_id HAVING COUNT(*) > 1 [Int(0)]
-- > chunk-units: SELECT customer_id, customer_id, COUNT( * ), MAX( IFNULL(total,0) ) FROM orders WHERE (customer_id) IN (?) GROUP BY customer_id HAVING COUNT(*) > 1 ORDER BY customer_id [Int(0)]
-- > refresh: SELECT customer_id, COUNT( * ), MAX( IFNULL(total,0) ) FROM orders WHERE ((customer_id) IN (?,?,?) OR ((customer_id) IS NULL) OR ((customer_id) <=> ?)) GROUP BY customer_id HAVING COUNT(*) > 1 [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > chunk-units: SELECT customer_id, customer_id, COUNT( * ), MAX( IFNULL(total,0) ) FROM orders WHERE ((customer_id) IN (?,?,?) OR ((customer_id) IS NULL) OR ((customer_id) <=> ?)) GROUP BY customer_id HAVING COUNT(*) > 1 ORDER BY customer_id [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > refresh: SELECT customer_id, COUNT( * ), MAX( IFNULL(total,0) ) FROM orders WHERE ((customer_id) BETWEEN 1 AND 5 OR (customer_id) IN (9)) GROUP BY customer_id HAVING COUNT(*) > 1 []
-- > chunk-units: SELECT customer_id, customer_id, COUNT( * ), MAX( IFNULL(total,0) ) FROM orders WHERE ((customer_id) BETWEEN 1 AND 5 OR (customer_id) IN (9)) GROUP BY customer_id HAVING COUNT(*) > 1 ORDER BY customer_id []
-- > units: SELECT customer_id, customer_id, COUNT( * ), MAX( IFNULL(total,0) ) FROM orders GROUP BY customer_id HAVING COUNT(*) > 1 ORDER BY customer_id
-- > build: SELECT UNIX_TIMESTAMP(customer_id) AS `_lv_ts0`, UNIX_TIMESTAMP(COUNT(*)) AS `_lv_ts1`, UNIX_TIMESTAMP(MAX(IFNULL(total, 0))) AS `_lv_ts2`, customer_id, COUNT( * ), MAX( IFNULL(total,0) ) FROM orders GROUP BY customer_id HAVING COUNT(*) > 1
-- > refresh: SELECT UNIX_TIMESTAMP(customer_id) AS `_lv_ts0`, UNIX_TIMESTAMP(COUNT(*)) AS `_lv_ts1`, UNIX_TIMESTAMP(MAX(IFNULL(total, 0))) AS `_lv_ts2`, customer_id, COUNT( * ), MAX( IFNULL(total,0) ) FROM orders WHERE (customer_id) IN (?) GROUP BY customer_id HAVING COUNT(*) > 1 [Int(0)]
-- > chunk-units: SELECT UNIX_TIMESTAMP(customer_id), customer_id, COUNT( * ), MAX( IFNULL(total,0) ) FROM orders WHERE (customer_id) IN (?) GROUP BY customer_id HAVING COUNT(*) > 1 ORDER BY UNIX_TIMESTAMP(customer_id) [Int(0)]
-- > units: SELECT UNIX_TIMESTAMP(customer_id), customer_id, COUNT( * ), MAX( IFNULL(total,0) ) FROM orders GROUP BY customer_id HAVING COUNT(*) > 1 ORDER BY UNIX_TIMESTAMP(customer_id)
-- > units: SELECT CAST(customer_id AS CHAR), customer_id, COUNT( * ), MAX( IFNULL(total,0) ) FROM orders GROUP BY customer_id HAVING COUNT(*) > 1 ORDER BY CAST(customer_id AS CHAR)
CREATE VIEW v AS SELECT status AS st, COUNT(*) AS n FROM orders GROUP BY st
-- = Grouped build=28ea9bfe86f7f895 refresh=7745385d1e851ade chunk-units=d5070f2db48c5fee units=f20083a00ae64ee9
-- > build: SELECT status AS st, COUNT(*) AS n FROM orders GROUP BY st
-- > refresh: SELECT status AS st, COUNT(*) AS n FROM orders WHERE (status) IN (?) GROUP BY st [Int(0)]
-- > chunk-units: SELECT status, status AS st, COUNT(*) AS n FROM orders WHERE (status) IN (?) GROUP BY st ORDER BY status [Int(0)]
-- > refresh: SELECT status AS st, COUNT(*) AS n FROM orders WHERE ((status) IN (?,?,?) OR ((status) IS NULL) OR ((status) <=> ?)) GROUP BY st [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > chunk-units: SELECT status, status AS st, COUNT(*) AS n FROM orders WHERE ((status) IN (?,?,?) OR ((status) IS NULL) OR ((status) <=> ?)) GROUP BY st ORDER BY status [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > refresh: SELECT status AS st, COUNT(*) AS n FROM orders WHERE ((status) BETWEEN 1 AND 5 OR (status) IN (9)) GROUP BY st []
-- > chunk-units: SELECT status, status AS st, COUNT(*) AS n FROM orders WHERE ((status) BETWEEN 1 AND 5 OR (status) IN (9)) GROUP BY st ORDER BY status []
-- > units: SELECT status, status AS st, COUNT(*) AS n FROM orders GROUP BY st ORDER BY status
-- > build: SELECT UNIX_TIMESTAMP(status) AS `_lv_ts0`, UNIX_TIMESTAMP(COUNT(*)) AS `_lv_ts1`, status AS st, COUNT(*) AS n FROM orders GROUP BY st
-- > refresh: SELECT UNIX_TIMESTAMP(status) AS `_lv_ts0`, UNIX_TIMESTAMP(COUNT(*)) AS `_lv_ts1`, status AS st, COUNT(*) AS n FROM orders WHERE (status) IN (?) GROUP BY st [Int(0)]
-- > chunk-units: SELECT UNIX_TIMESTAMP(status), status AS st, COUNT(*) AS n FROM orders WHERE (status) IN (?) GROUP BY st ORDER BY UNIX_TIMESTAMP(status) [Int(0)]
-- > units: SELECT UNIX_TIMESTAMP(status), status AS st, COUNT(*) AS n FROM orders GROUP BY st ORDER BY UNIX_TIMESTAMP(status)
-- > units: SELECT CAST(status AS CHAR), status AS st, COUNT(*) AS n FROM orders GROUP BY st ORDER BY CAST(status AS CHAR)
CREATE VIEW v AS SELECT c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id GROUP BY c.name
-- = Grouped build=57fed925606c1f3c refresh=d087c85c25e3df1e chunk-units=8dbb326e613b57d1 units=f689b1eccee047b0 lookup=87216393d64a453b hop=61b44810cd1705b2 seed=6543314fe8388aec
-- > build: SELECT c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id GROUP BY c.name
-- > refresh: SELECT c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE (c.name) IN (?) GROUP BY c.name [Int(0)]
-- > chunk-units: SELECT c.name, c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE (c.name) IN (?) GROUP BY c.name ORDER BY c.name [Int(0)]
-- > refresh: SELECT c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE ((c.name) IN (?,?,?) OR ((c.name) IS NULL) OR ((c.name) <=> ?)) GROUP BY c.name [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > chunk-units: SELECT c.name, c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE ((c.name) IN (?,?,?) OR ((c.name) IS NULL) OR ((c.name) <=> ?)) GROUP BY c.name ORDER BY c.name [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > refresh: SELECT c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE ((c.name) BETWEEN 1 AND 5 OR (c.name) IN (9)) GROUP BY c.name []
-- > chunk-units: SELECT c.name, c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE ((c.name) BETWEEN 1 AND 5 OR (c.name) IN (9)) GROUP BY c.name ORDER BY c.name []
-- > units: SELECT c.name, c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id GROUP BY c.name ORDER BY c.name
-- > build: SELECT UNIX_TIMESTAMP(c.name) AS `_lv_ts0`, UNIX_TIMESTAMP(COUNT(*)) AS `_lv_ts1`, c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id GROUP BY c.name
-- > refresh: SELECT UNIX_TIMESTAMP(c.name) AS `_lv_ts0`, UNIX_TIMESTAMP(COUNT(*)) AS `_lv_ts1`, c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE (c.name) IN (?) GROUP BY c.name [Int(0)]
-- > chunk-units: SELECT UNIX_TIMESTAMP(c.name), c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE (c.name) IN (?) GROUP BY c.name ORDER BY UNIX_TIMESTAMP(c.name) [Int(0)]
-- > units: SELECT UNIX_TIMESTAMP(c.name), c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id GROUP BY c.name ORDER BY UNIX_TIMESTAMP(c.name)
-- > units: SELECT CAST(c.name AS CHAR), c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id GROUP BY c.name ORDER BY CAST(c.name AS CHAR)
-- > lookup: ("SELECT c.name FROM `db`.`customers` AS `c` WHERE EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `customer_id` UNION ALL SELECT CAST(? AS SIGNED)) AS `o` WHERE (c.id = o.customer_id))", [Int(0), Int(0)])
-- > lookup: SELECT c.name FROM `db`.`customers` AS `c` WHERE EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `customer_id` UNION ALL SELECT CAST(? AS SIGNED) UNION ALL SELECT CAST(? AS SIGNED)) AS `o` WHERE (c.id = o.customer_id))
-- > hop: SELECT DISTINCT `c`.`id`, c.name FROM `db`.`customers` AS `c` WHERE true AND (`c`.`id`) IN (0,1) []
-- > hop: SELECT 0 AS `__lnk`, `t0`.* FROM (SELECT DISTINCT `c`.`id`, c.name FROM `db`.`customers` AS `c` WHERE true AND ((`c`.`id`) IN (?))) AS `t0` UNION ALL SELECT 1 AS `__lnk`, `t1`.* FROM (SELECT DISTINCT `c`.`id`, c.name FROM `db`.`customers` AS `c` WHERE true AND ((`c`.`id`) IN (?))) AS `t1` [Bytes("0"), Bytes("1")]
-- > seed: SELECT `id`, `region_id`, `id`, `name`, `region_id` FROM `db`.`customers` WHERE `region_id` IS NOT NULL
CREATE VIEW v AS SELECT id, SUM(total) OVER w AS run FROM orders WINDOW w AS (PARTITION BY customer_id ORDER BY id)
-- = Grouped build=4958cc1fd5e01658 refresh=8dabdc5393dc3e1c chunk-units=89c84453945d549f units=22d8dfdcb94800d6
-- > build: SELECT id, SUM(total) OVER w AS run, customer_id AS `_lv_u0` FROM orders WINDOW w AS (PARTITION BY customer_id ORDER BY id)
-- > refresh: SELECT id, SUM(total) OVER w AS run, customer_id AS `_lv_u0` FROM orders WHERE (customer_id) IN (?) WINDOW w AS (PARTITION BY customer_id ORDER BY id) [Int(0)]
-- > chunk-units: SELECT DISTINCT customer_id FROM orders WHERE (customer_id) IN (?) ORDER BY customer_id [Int(0)]
-- > refresh: SELECT id, SUM(total) OVER w AS run, customer_id AS `_lv_u0` FROM orders WHERE ((customer_id) IN (?,?,?) OR ((customer_id) IS NULL) OR ((customer_id) <=> ?)) WINDOW w AS (PARTITION BY customer_id ORDER BY id) [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > chunk-units: SELECT DISTINCT customer_id FROM orders WHERE ((customer_id) IN (?,?,?) OR ((customer_id) IS NULL) OR ((customer_id) <=> ?)) ORDER BY customer_id [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > refresh: SELECT id, SUM(total) OVER w AS run, customer_id AS `_lv_u0` FROM orders WHERE ((customer_id) BETWEEN 1 AND 5 OR (customer_id) IN (9)) WINDOW w AS (PARTITION BY customer_id ORDER BY id) []
-- > chunk-units: SELECT DISTINCT customer_id FROM orders WHERE ((customer_id) BETWEEN 1 AND 5 OR (customer_id) IN (9)) ORDER BY customer_id []
-- > units: SELECT DISTINCT customer_id FROM orders ORDER BY customer_id
-- > build: SELECT UNIX_TIMESTAMP(id) AS `_lv_ts0`, UNIX_TIMESTAMP(SUM(total) OVER w) AS `_lv_ts1`, UNIX_TIMESTAMP(customer_id) AS `_lv_ts2`, id, SUM(total) OVER w AS run, customer_id AS `_lv_u0` FROM orders WINDOW w AS (PARTITION BY customer_id ORDER BY id)
-- > refresh: SELECT UNIX_TIMESTAMP(id) AS `_lv_ts0`, UNIX_TIMESTAMP(SUM(total) OVER w) AS `_lv_ts1`, UNIX_TIMESTAMP(customer_id) AS `_lv_ts2`, id, SUM(total) OVER w AS run, customer_id AS `_lv_u0` FROM orders WHERE (customer_id) IN (?) WINDOW w AS (PARTITION BY customer_id ORDER BY id) [Int(0)]
-- > chunk-units: SELECT DISTINCT UNIX_TIMESTAMP(customer_id) FROM orders WHERE (customer_id) IN (?) ORDER BY UNIX_TIMESTAMP(customer_id) [Int(0)]
-- > units: SELECT DISTINCT UNIX_TIMESTAMP(customer_id) FROM orders ORDER BY UNIX_TIMESTAMP(customer_id)
-- > units: SELECT DISTINCT CAST(customer_id AS CHAR) FROM orders ORDER BY CAST(customer_id AS CHAR)
CREATE VIEW v AS SELECT id, total FROM orders ORDER BY total DESC, id LIMIT 3
-- = Global build=6fb5bb5f29db32ca
-- > build: SELECT id, total FROM orders ORDER BY total DESC, id LIMIT 3
-- > build: SELECT UNIX_TIMESTAMP(id) AS `_lv_ts0`, UNIX_TIMESTAMP(total) AS `_lv_ts1`, id, total FROM orders ORDER BY total DESC, id LIMIT 3
CREATE VIEW v AS SELECT COUNT(*) AS n FROM orders WHERE status = 'new'
-- = Global build=01616897b4e44983
-- > build: SELECT COUNT(*) AS n FROM orders WHERE status = 'new'
-- > build: SELECT UNIX_TIMESTAMP(COUNT(*)) AS `_lv_ts0`, COUNT(*) AS n FROM orders WHERE status = 'new'
CREATE VIEW v (a, b) AS SELECT DISTINCT id,   total FROM orders /* kept */ LIMIT 3
-- = Full("LIMIT without ORDER BY") full=8209394b5c2df6d0
-- > full: WITH `_lv_cols` (`a`, `b`) AS (SELECT DISTINCT id,   total FROM orders /* kept */ LIMIT 3) SELECT * FROM `_lv_cols`
CREATE VIEW v AS SELECT id FROM orders UNION SELECT id FROM customers
-- = Full("set operation (UNION/INTERSECT/EXCEPT)") full=36d40406bebbe650
-- > full: SELECT id FROM orders UNION SELECT id FROM customers
CREATE VIEW v AS SELECT o.id FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE c.id IS NULL AND o.total > 0
-- = Spj build=df29edcb77b91b04 refresh=fdcfe54ba87a4494 chunk-units=e2d44aa4bacb691e units=8dbacae283cfdaae lookup=bb819e32f56c6520 hop=50b16e32ae35cfbb seed=e37086300ee48df5
-- > build: SELECT o.id FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE c.id IS NULL AND o.total > 0
-- > refresh: SELECT o.id FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE (c.id IS NULL AND o.total > 0) AND ((`o`.`id`) IN (?)) [Int(0)]
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE (c.id IS NULL AND o.total > 0) AND ((`o`.`id`) IN (?)) ORDER BY `o`.`id` [Int(0)]
-- > refresh: SELECT o.id FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE (c.id IS NULL AND o.total > 0) AND (((`o`.`id`) IN (?,?,?) OR ((`o`.`id`) IS NULL) OR ((`o`.`id`) <=> ?))) [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE (c.id IS NULL AND o.total > 0) AND (((`o`.`id`) IN (?,?,?) OR ((`o`.`id`) IS NULL) OR ((`o`.`id`) <=> ?))) ORDER BY `o`.`id` [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > refresh: SELECT o.id FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE (c.id IS NULL AND o.total > 0) AND (((`o`.`id`) BETWEEN 1 AND 5 OR (`o`.`id`) IN (9))) []
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE (c.id IS NULL AND o.total > 0) AND (((`o`.`id`) BETWEEN 1 AND 5 OR (`o`.`id`) IN (9))) ORDER BY `o`.`id` []
-- > units: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE c.id IS NULL AND o.total > 0 ORDER BY `o`.`id`
-- > build: SELECT UNIX_TIMESTAMP(o.id) AS `_lv_ts0`, o.id FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE c.id IS NULL AND o.total > 0
-- > refresh: SELECT UNIX_TIMESTAMP(o.id) AS `_lv_ts0`, o.id FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE (c.id IS NULL AND o.total > 0) AND ((`o`.`id`) IN (?)) [Int(0)]
-- > chunk-units: SELECT DISTINCT UNIX_TIMESTAMP(o.id) FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE (c.id IS NULL AND o.total > 0) AND ((`o`.`id`) IN (?)) ORDER BY UNIX_TIMESTAMP(o.id) [Int(0)]
-- > units: SELECT DISTINCT UNIX_TIMESTAMP(o.id) FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE c.id IS NULL AND o.total > 0 ORDER BY UNIX_TIMESTAMP(o.id)
-- > units: SELECT DISTINCT CAST(`o`.`id` AS CHAR) FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE c.id IS NULL AND o.total > 0 ORDER BY CAST(`o`.`id` AS CHAR)
-- > lookup: ("SELECT DISTINCT `o`.`id` FROM orders o JOIN (SELECT CAST(? AS SIGNED) AS `id` UNION ALL SELECT CAST(? AS SIGNED)) AS `c` ON c.id = o.customer_id WHERE (o.total > 0)", [Int(100), Int(100)])
-- > lookup: SELECT DISTINCT `o`.`id` FROM orders o JOIN (SELECT CAST(? AS SIGNED) AS `id` UNION ALL SELECT CAST(? AS SIGNED) UNION ALL SELECT CAST(? AS SIGNED)) AS `c` ON c.id = o.customer_id WHERE (o.total > 0)
-- > hop: SELECT DISTINCT `o`.`customer_id`, `o`.`id` FROM `db`.`orders` AS `o` WHERE true AND (`o`.`customer_id`) IN (0,1) []
-- > hop: SELECT 0 AS `__lnk`, `t0`.* FROM (SELECT DISTINCT `o`.`customer_id`, `o`.`id` FROM `db`.`orders` AS `o` WHERE true AND ((`o`.`customer_id`) IN (?))) AS `t0` UNION ALL SELECT 1 AS `__lnk`, `t1`.* FROM (SELECT DISTINCT `o`.`customer_id`, `o`.`id` FROM `db`.`orders` AS `o` WHERE true AND ((`o`.`customer_id`) IN (?))) AS `t1` [Bytes("0"), Bytes("1")]
-- > seed: SELECT `id`, `region_id`, `id`, `region_id` FROM `db`.`customers` WHERE `region_id` IS NOT NULL
CREATE VIEW v AS SELECT o.id, d.x FROM orders o LEFT JOIN (SELECT id, COALESCE(name, 'none') AS x FROM customers) d ON d.id = o.customer_id
-- = Spj build=45d45526c8d47660 refresh=07005c6656aa4568 chunk-units=203d2acedf21feb1 units=50c79b8fcc3e2a00 keys=eec43b2099664203 hop=50b16e32ae35cfbb seed=e37086300ee48df5
-- > build: SELECT `o`.id AS `id`, IF(`customers`.`id` IS NULL, NULL, COALESCE(`customers`.name, 'none')) AS `x`, `customers`.`id` AS `_lv_a1_pk0` FROM orders o LEFT JOIN customers ON (`customers`.id = `o`.customer_id)
-- > refresh: SELECT `o`.id AS `id`, IF(`customers`.`id` IS NULL, NULL, COALESCE(`customers`.name, 'none')) AS `x`, `customers`.`id` AS `_lv_a1_pk0` FROM orders o LEFT JOIN customers ON (`customers`.id = `o`.customer_id) WHERE (`o`.`id`) IN (?) [Int(0)]
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN customers ON (`customers`.id = `o`.customer_id) WHERE (`o`.`id`) IN (?) ORDER BY `o`.`id` [Int(0)]
-- > refresh: SELECT `o`.id AS `id`, IF(`customers`.`id` IS NULL, NULL, COALESCE(`customers`.name, 'none')) AS `x`, `customers`.`id` AS `_lv_a1_pk0` FROM orders o LEFT JOIN customers ON (`customers`.id = `o`.customer_id) WHERE ((`o`.`id`) IN (?,?,?) OR ((`o`.`id`) IS NULL) OR ((`o`.`id`) <=> ?)) [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN customers ON (`customers`.id = `o`.customer_id) WHERE ((`o`.`id`) IN (?,?,?) OR ((`o`.`id`) IS NULL) OR ((`o`.`id`) <=> ?)) ORDER BY `o`.`id` [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > refresh: SELECT `o`.id AS `id`, IF(`customers`.`id` IS NULL, NULL, COALESCE(`customers`.name, 'none')) AS `x`, `customers`.`id` AS `_lv_a1_pk0` FROM orders o LEFT JOIN customers ON (`customers`.id = `o`.customer_id) WHERE ((`o`.`id`) BETWEEN 1 AND 5 OR (`o`.`id`) IN (9)) []
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN customers ON (`customers`.id = `o`.customer_id) WHERE ((`o`.`id`) BETWEEN 1 AND 5 OR (`o`.`id`) IN (9)) ORDER BY `o`.`id` []
-- > units: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN customers ON (`customers`.id = `o`.customer_id) ORDER BY `o`.`id`
-- > refresh: SELECT `o`.id AS `id`, IF(`customers`.`id` IS NULL, NULL, COALESCE(`customers`.name, 'none')) AS `x`, `customers`.`id` AS `_lv_a1_pk0` FROM orders o LEFT JOIN customers ON (`customers`.id = `o`.customer_id) WHERE ((`o`.`id`) IN (?,?) OR ((`o`.`id`) IS NULL) OR ((`o`.`id`) BETWEEN ? - INTERVAL 1 HOUR AND ? + INTERVAL 1 HOUR AND CAST((`o`.`id`) AS DATETIME(6)) = ?) OR ((`o`.`id`) <=> ?)) [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN customers ON (`customers`.id = `o`.customer_id) WHERE ((`o`.`id`) IN (?,?) OR ((`o`.`id`) IS NULL) OR ((`o`.`id`) BETWEEN ? - INTERVAL 1 HOUR AND ? + INTERVAL 1 HOUR AND CAST((`o`.`id`) AS DATETIME(6)) = ?) OR ((`o`.`id`) <=> ?)) ORDER BY `o`.`id` [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > units: SELECT DISTINCT CAST(`o`.`id` AS CHAR) FROM orders o LEFT JOIN customers ON (`customers`.id = `o`.customer_id) ORDER BY CAST(`o`.`id` AS CHAR)
-- > keys: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN customers ON (`customers`.id = `o`.customer_id) WHERE (`customers`.`id`) IN (?) [Int(0)]
-- > keys: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN customers ON (`customers`.id = `o`.customer_id) WHERE ((`customers`.`id`) IN (?,?,?) OR ((`customers`.`id`) IS NULL) OR ((`customers`.`id`) <=> ?)) [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > keys: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN customers ON (`customers`.id = `o`.customer_id) WHERE ((`customers`.`id`) BETWEEN 1 AND 5 OR (`customers`.`id`) IN (9)) []
-- > hop: SELECT DISTINCT `o`.`customer_id`, `o`.`id` FROM `db`.`orders` AS `o` WHERE true AND (`o`.`customer_id`) IN (0,1) []
-- > hop: SELECT 0 AS `__lnk`, `t0`.* FROM (SELECT DISTINCT `o`.`customer_id`, `o`.`id` FROM `db`.`orders` AS `o` WHERE true AND ((`o`.`customer_id`) IN (?))) AS `t0` UNION ALL SELECT 1 AS `__lnk`, `t1`.* FROM (SELECT DISTINCT `o`.`customer_id`, `o`.`id` FROM `db`.`orders` AS `o` WHERE true AND ((`o`.`customer_id`) IN (?))) AS `t1` [Bytes("0"), Bytes("1")]
-- > seed: SELECT `id`, `region_id`, `id`, `region_id` FROM `db`.`customers` WHERE `region_id` IS NOT NULL
CREATE VIEW v AS SELECT o.id, (SELECT c.name FROM customers c WHERE c.id = o.customer_id) AS n FROM orders o
-- = Spj build=baeeaa28f434c6d6 refresh=77bd795bf3c010e0 chunk-units=4340462e7d0812bd units=1dcab1a2df47c929 keys=7836952f1e4c7260 hop=50b16e32ae35cfbb seed=e37086300ee48df5
-- > build: SELECT o.id, `c`.`name` AS `n`, `c`.`id` AS `_lv_a1_pk0` FROM orders o LEFT JOIN `db`.`customers` AS `c` ON (`c`.`id` = o.customer_id)
-- > refresh: SELECT o.id, `c`.`name` AS `n`, `c`.`id` AS `_lv_a1_pk0` FROM orders o LEFT JOIN `db`.`customers` AS `c` ON (`c`.`id` = o.customer_id) WHERE (`o`.`id`) IN (?) [Int(0)]
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN `db`.`customers` AS `c` ON (`c`.`id` = o.customer_id) WHERE (`o`.`id`) IN (?) ORDER BY `o`.`id` [Int(0)]
-- > refresh: SELECT o.id, `c`.`name` AS `n`, `c`.`id` AS `_lv_a1_pk0` FROM orders o LEFT JOIN `db`.`customers` AS `c` ON (`c`.`id` = o.customer_id) WHERE ((`o`.`id`) IN (?,?,?) OR ((`o`.`id`) IS NULL) OR ((`o`.`id`) <=> ?)) [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN `db`.`customers` AS `c` ON (`c`.`id` = o.customer_id) WHERE ((`o`.`id`) IN (?,?,?) OR ((`o`.`id`) IS NULL) OR ((`o`.`id`) <=> ?)) ORDER BY `o`.`id` [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > refresh: SELECT o.id, `c`.`name` AS `n`, `c`.`id` AS `_lv_a1_pk0` FROM orders o LEFT JOIN `db`.`customers` AS `c` ON (`c`.`id` = o.customer_id) WHERE ((`o`.`id`) BETWEEN 1 AND 5 OR (`o`.`id`) IN (9)) []
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN `db`.`customers` AS `c` ON (`c`.`id` = o.customer_id) WHERE ((`o`.`id`) BETWEEN 1 AND 5 OR (`o`.`id`) IN (9)) ORDER BY `o`.`id` []
-- > units: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN `db`.`customers` AS `c` ON (`c`.`id` = o.customer_id) ORDER BY `o`.`id`
-- > refresh: SELECT o.id, `c`.`name` AS `n`, `c`.`id` AS `_lv_a1_pk0` FROM orders o LEFT JOIN `db`.`customers` AS `c` ON (`c`.`id` = o.customer_id) WHERE ((`o`.`id`) IN (?,?) OR ((`o`.`id`) IS NULL) OR ((`o`.`id`) BETWEEN ? - INTERVAL 1 HOUR AND ? + INTERVAL 1 HOUR AND CAST((`o`.`id`) AS DATETIME(6)) = ?) OR ((`o`.`id`) <=> ?)) [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN `db`.`customers` AS `c` ON (`c`.`id` = o.customer_id) WHERE ((`o`.`id`) IN (?,?) OR ((`o`.`id`) IS NULL) OR ((`o`.`id`) BETWEEN ? - INTERVAL 1 HOUR AND ? + INTERVAL 1 HOUR AND CAST((`o`.`id`) AS DATETIME(6)) = ?) OR ((`o`.`id`) <=> ?)) ORDER BY `o`.`id` [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > units: SELECT DISTINCT CAST(`o`.`id` AS CHAR) FROM orders o LEFT JOIN `db`.`customers` AS `c` ON (`c`.`id` = o.customer_id) ORDER BY CAST(`o`.`id` AS CHAR)
-- > keys: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN `db`.`customers` AS `c` ON (`c`.`id` = o.customer_id) WHERE (`c`.`id`) IN (?) [Int(0)]
-- > keys: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN `db`.`customers` AS `c` ON (`c`.`id` = o.customer_id) WHERE ((`c`.`id`) IN (?,?,?) OR ((`c`.`id`) IS NULL) OR ((`c`.`id`) <=> ?)) [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > keys: SELECT DISTINCT `o`.`id` FROM orders o LEFT JOIN `db`.`customers` AS `c` ON (`c`.`id` = o.customer_id) WHERE ((`c`.`id`) BETWEEN 1 AND 5 OR (`c`.`id`) IN (9)) []
-- > hop: SELECT DISTINCT `o`.`customer_id`, `o`.`id` FROM `db`.`orders` AS `o` WHERE true AND (`o`.`customer_id`) IN (0,1) []
-- > hop: SELECT 0 AS `__lnk`, `t0`.* FROM (SELECT DISTINCT `o`.`customer_id`, `o`.`id` FROM `db`.`orders` AS `o` WHERE true AND ((`o`.`customer_id`) IN (?))) AS `t0` UNION ALL SELECT 1 AS `__lnk`, `t1`.* FROM (SELECT DISTINCT `o`.`customer_id`, `o`.`id` FROM `db`.`orders` AS `o` WHERE true AND ((`o`.`customer_id`) IN (?))) AS `t1` [Bytes("0"), Bytes("1")]
-- > seed: SELECT `id`, `region_id`, `id`, `region_id` FROM `db`.`customers` WHERE `region_id` IS NOT NULL
CREATE VIEW v AS SELECT o.id FROM orders o WHERE o.status NOT IN (SELECT c.name FROM customers c)
-- = Full("IN subquery over `customers`: the units a cascade from `regions` changes are not known") full=9cf5248a65f22162
-- > full: SELECT o.id FROM orders o WHERE o.status NOT IN (SELECT c.name FROM customers c)
CREATE VIEW v AS SELECT c.region_id, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE o.status = 'x' AND EXISTS (SELECT 1 FROM fl f, ki k WHERE k.id = f.kind AND f.oid = o.id) GROUP BY c.region_id
-- = Grouped build=6c1565c4b56a5575 refresh=edeb050a508961fa chunk-units=4bc6906137f878a2 units=4723615d41dc32a1 lookup=77a3ebfc0292b8d7 combination=89029d7cbd6dab8e hop=bd62d00633735c1f
-- > build: SELECT c.region_id, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE (o.status = 'x') AND (EXISTS (SELECT 1 FROM `db`.`fl` AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind AND `f`.oid = o.id))) GROUP BY c.region_id
-- > refresh: SELECT c.region_id, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE ((o.status = 'x') AND (EXISTS (SELECT 1 FROM `db`.`fl` AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind AND `f`.oid = o.id)))) AND ((c.region_id) IN (?)) GROUP BY c.region_id [Int(0)]
-- > chunk-units: SELECT c.region_id, c.region_id, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE ((o.status = 'x') AND (EXISTS (SELECT 1 FROM `db`.`fl` AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind AND `f`.oid = o.id)))) AND ((c.region_id) IN (?)) GROUP BY c.region_id ORDER BY c.region_id [Int(0)]
-- > refresh: SELECT c.region_id, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE ((o.status = 'x') AND (EXISTS (SELECT 1 FROM `db`.`fl` AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind AND `f`.oid = o.id)))) AND (((c.region_id) IN (?,?,?) OR ((c.region_id) IS NULL) OR ((c.region_id) <=> ?))) GROUP BY c.region_id [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > chunk-units: SELECT c.region_id, c.region_id, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE ((o.status = 'x') AND (EXISTS (SELECT 1 FROM `db`.`fl` AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind AND `f`.oid = o.id)))) AND (((c.region_id) IN (?,?,?) OR ((c.region_id) IS NULL) OR ((c.region_id) <=> ?))) GROUP BY c.region_id ORDER BY c.region_id [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > refresh: SELECT c.region_id, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE ((o.status = 'x') AND (EXISTS (SELECT 1 FROM `db`.`fl` AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind AND `f`.oid = o.id)))) AND (((c.region_id) BETWEEN 1 AND 5 OR (c.region_id) IN (9))) GROUP BY c.region_id []
-- > chunk-units: SELECT c.region_id, c.region_id, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE ((o.status = 'x') AND (EXISTS (SELECT 1 FROM `db`.`fl` AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind AND `f`.oid = o.id)))) AND (((c.region_id) BETWEEN 1 AND 5 OR (c.region_id) IN (9))) GROUP BY c.region_id ORDER BY c.region_id []
-- > units: SELECT c.region_id, c.region_id, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE (o.status = 'x') AND (EXISTS (SELECT 1 FROM `db`.`fl` AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind AND `f`.oid = o.id))) GROUP BY c.region_id ORDER BY c.region_id
-- > build: SELECT UNIX_TIMESTAMP(c.region_id) AS `_lv_ts0`, UNIX_TIMESTAMP(COUNT(*)) AS `_lv_ts1`, c.region_id, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE (o.status = 'x') AND (EXISTS (SELECT 1 FROM `db`.`fl` AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind AND `f`.oid = o.id))) GROUP BY c.region_id
-- > refresh: SELECT UNIX_TIMESTAMP(c.region_id) AS `_lv_ts0`, UNIX_TIMESTAMP(COUNT(*)) AS `_lv_ts1`, c.region_id, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE ((o.status = 'x') AND (EXISTS (SELECT 1 FROM `db`.`fl` AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind AND `f`.oid = o.id)))) AND ((c.region_id) IN (?)) GROUP BY c.region_id [Int(0)]
-- > chunk-units: SELECT UNIX_TIMESTAMP(c.region_id), c.region_id, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE ((o.status = 'x') AND (EXISTS (SELECT 1 FROM `db`.`fl` AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind AND `f`.oid = o.id)))) AND ((c.region_id) IN (?)) GROUP BY c.region_id ORDER BY UNIX_TIMESTAMP(c.region_id) [Int(0)]
-- > units: SELECT UNIX_TIMESTAMP(c.region_id), c.region_id, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE (o.status = 'x') AND (EXISTS (SELECT 1 FROM `db`.`fl` AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind AND `f`.oid = o.id))) GROUP BY c.region_id ORDER BY UNIX_TIMESTAMP(c.region_id)
-- > units: SELECT CAST(c.region_id AS CHAR), c.region_id, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE (o.status = 'x') AND (EXISTS (SELECT 1 FROM `db`.`fl` AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind AND `f`.oid = o.id))) GROUP BY c.region_id ORDER BY CAST(c.region_id AS CHAR)
-- > lookup: ("SELECT c.region_id FROM `db`.`customers` AS `c` WHERE EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `id`, CAST(? AS SIGNED) AS `customer_id`, CAST(UNHEX(?) AS CHAR CHARACTER SET utf8mb4) AS `status` UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED), CAST(UNHEX(?) AS CHAR CHARACTER SET utf8mb4)) AS `o` WHERE (c.id = o.customer_id) AND (o.status = 'x') AND (EXISTS (SELECT 1 FROM `db`.`fl` AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind AND `f`.oid = o.id))))", [Int(0), Int(1), Int(2), Int(0), Int(1), Int(2)])
-- > lookup: SELECT c.region_id FROM `db`.`customers` AS `c` WHERE EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `id`, CAST(? AS SIGNED) AS `customer_id`, CAST(UNHEX(?) AS CHAR CHARACTER SET utf8mb4) AS `status` UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED), CAST(UNHEX(?) AS CHAR CHARACTER SET utf8mb4) UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED), CAST(UNHEX(?) AS CHAR CHARACTER SET utf8mb4)) AS `o` WHERE (c.id = o.customer_id) AND (o.status = 'x') AND (EXISTS (SELECT 1 FROM `db`.`fl` AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind AND `f`.oid = o.id))))
-- > lookup: ("SELECT c.region_id FROM `db`.`customers` AS `c` WHERE (true) AND EXISTS (SELECT 1 FROM `db`.`orders` AS `o` WHERE (c.id = o.customer_id) AND (o.status = 'x') AND EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `oid`, CAST(? AS SIGNED) AS `kind` UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED)) AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind) AND (`f`.oid = o.id)))", [Int(200), Int(201), Int(200), Int(201)])
-- > lookup: SELECT c.region_id FROM `db`.`customers` AS `c` WHERE (true) AND EXISTS (SELECT 1 FROM `db`.`orders` AS `o` WHERE (c.id = o.customer_id) AND (o.status = 'x') AND EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `oid`, CAST(? AS SIGNED) AS `kind` UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED) UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED)) AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind) AND (`f`.oid = o.id)))
-- > combination: ("SELECT c.region_id FROM `db`.`customers` AS `c` WHERE (true) AND EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `id`, CAST(? AS SIGNED) AS `customer_id`, CAST(UNHEX(?) AS CHAR CHARACTER SET utf8mb4) AS `status` UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED), CAST(UNHEX(?) AS CHAR CHARACTER SET utf8mb4)) AS `o` WHERE (c.id = o.customer_id) AND (o.status = 'x') AND EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `oid`, CAST(? AS SIGNED) AS `kind` UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED)) AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind) AND (`f`.oid = o.id)))", [Int(0), Int(1), Int(2), Int(0), Int(1), Int(2), Int(200), Int(201), Int(200), Int(201)])
-- > combination: SELECT c.region_id FROM `db`.`customers` AS `c` WHERE (true) AND EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `id`, CAST(? AS SIGNED) AS `customer_id`, CAST(UNHEX(?) AS CHAR CHARACTER SET utf8mb4) AS `status` UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED), CAST(UNHEX(?) AS CHAR CHARACTER SET utf8mb4) UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED), CAST(UNHEX(?) AS CHAR CHARACTER SET utf8mb4)) AS `o` WHERE (c.id = o.customer_id) AND (o.status = 'x') AND EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `oid`, CAST(? AS SIGNED) AS `kind` UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED) UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED)) AS `f`, `db`.`ki` AS `k` WHERE (`k`.id = `f`.kind) AND (`f`.oid = o.id)))
-- > combination: ("SELECT c.region_id FROM `db`.`customers` AS `c` WHERE (true) AND EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `id`, CAST(? AS SIGNED) AS `customer_id`, CAST(UNHEX(?) AS CHAR CHARACTER SET utf8mb4) AS `status` UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED), CAST(UNHEX(?) AS CHAR CHARACTER SET utf8mb4)) AS `o` WHERE (c.id = o.customer_id) AND (o.status = 'x') AND EXISTS (SELECT 1 FROM `db`.`fl` AS `f`, (SELECT CAST(? AS SIGNED) AS `id` UNION ALL SELECT CAST(? AS SIGNED)) AS `k` WHERE (`k`.id = `f`.kind) AND (`f`.oid = o.id)))", [Int(0), Int(1), Int(2), Int(0), Int(1), Int(2), Int(300), Int(300)])
-- > combination: SELECT c.region_id FROM `db`.`customers` AS `c` WHERE (true) AND EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `id`, CAST(? AS SIGNED) AS `customer_id`, CAST(UNHEX(?) AS CHAR CHARACTER SET utf8mb4) AS `status` UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED), CAST(UNHEX(?) AS CHAR CHARACTER SET utf8mb4) UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED), CAST(UNHEX(?) AS CHAR CHARACTER SET utf8mb4)) AS `o` WHERE (c.id = o.customer_id) AND (o.status = 'x') AND EXISTS (SELECT 1 FROM `db`.`fl` AS `f`, (SELECT CAST(? AS SIGNED) AS `id` UNION ALL SELECT CAST(? AS SIGNED) UNION ALL SELECT CAST(? AS SIGNED)) AS `k` WHERE (`k`.id = `f`.kind) AND (`f`.oid = o.id)))
-- > hop: SELECT DISTINCT `c`.`id`, c.region_id FROM `db`.`customers` AS `c` WHERE true AND (`c`.`id`) IN (0,1) []
-- > hop: SELECT 0 AS `__lnk`, `t0`.* FROM (SELECT DISTINCT `c`.`id`, c.region_id FROM `db`.`customers` AS `c` WHERE true AND ((`c`.`id`) IN (?))) AS `t0` UNION ALL SELECT 1 AS `__lnk`, `t1`.* FROM (SELECT DISTINCT `c`.`id`, c.region_id FROM `db`.`customers` AS `c` WHERE true AND ((`c`.`id`) IN (?))) AS `t1` [Bytes("0"), Bytes("1")]
CREATE VIEW v AS SELECT l.parent_id, i.id, MAX(v1.val) AS a FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 GROUP BY l.parent_id, i.id
-- = Grouped build=64a5d75687133c5c refresh=ec42197f744cc9bc chunk-units=ef995ef4d38a6b9e partial=3be3705faccf84ae units=4f01bbcf604cd1c5
-- > build: SELECT l.parent_id, i.id, MAX(v1.val) AS a FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 GROUP BY l.parent_id, i.id
-- > refresh: SELECT l.parent_id, i.id, MAX(v1.val) AS a FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 WHERE ((l.parent_id), (i.id)) IN ((?,?)) GROUP BY l.parent_id, i.id [Int(0), Int(1)]
-- > chunk-units: SELECT l.parent_id, i.id, l.parent_id, i.id, MAX(v1.val) AS a FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 WHERE ((l.parent_id), (i.id)) IN ((?,?)) GROUP BY l.parent_id, i.id ORDER BY l.parent_id, i.id [Int(0), Int(1)]
-- > refresh: SELECT l.parent_id, i.id, MAX(v1.val) AS a FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 WHERE (((l.parent_id), (i.id)) IN ((?,?),(?,?),(?,?)) OR ((l.parent_id) IS NULL AND (i.id) <=> ?) OR ((l.parent_id) <=> ? AND (i.id) <=> ?)) GROUP BY l.parent_id, i.id [Int(0), Int(1), Int(10), Int(11), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:01'"), Int(21), Time("'001:02:00.000005'"), Time("'001:02:01.000005'")]
-- > chunk-units: SELECT l.parent_id, i.id, l.parent_id, i.id, MAX(v1.val) AS a FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 WHERE (((l.parent_id), (i.id)) IN ((?,?),(?,?),(?,?)) OR ((l.parent_id) IS NULL AND (i.id) <=> ?) OR ((l.parent_id) <=> ? AND (i.id) <=> ?)) GROUP BY l.parent_id, i.id ORDER BY l.parent_id, i.id [Int(0), Int(1), Int(10), Int(11), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:01'"), Int(21), Time("'001:02:00.000005'"), Time("'001:02:01.000005'")]
-- > partial: SELECT l.parent_id, i.id, MAX(v1.val) AS a FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 WHERE (i.id) IN (?) GROUP BY l.parent_id, i.id [Int(0)]
-- > partial: SELECT l.parent_id, i.id, MAX(v1.val) AS a FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 WHERE ((i.id) IN (?,?,?) OR ((i.id) IS NULL) OR ((i.id) <=> ?)) GROUP BY l.parent_id, i.id [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > partial: SELECT l.parent_id, i.id, MAX(v1.val) AS a FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 WHERE ((i.id) BETWEEN 1 AND 5 OR (i.id) IN (9)) GROUP BY l.parent_id, i.id []
-- > units: SELECT l.parent_id, i.id, l.parent_id, i.id, MAX(v1.val) AS a FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 GROUP BY l.parent_id, i.id ORDER BY l.parent_id, i.id
-- > build: SELECT UNIX_TIMESTAMP(l.parent_id) AS `_lv_ts0`, UNIX_TIMESTAMP(i.id) AS `_lv_ts1`, UNIX_TIMESTAMP(MAX(v1.val)) AS `_lv_ts2`, l.parent_id, i.id, MAX(v1.val) AS a FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 GROUP BY l.parent_id, i.id
-- > refresh: SELECT UNIX_TIMESTAMP(l.parent_id) AS `_lv_ts0`, UNIX_TIMESTAMP(i.id) AS `_lv_ts1`, UNIX_TIMESTAMP(MAX(v1.val)) AS `_lv_ts2`, l.parent_id, i.id, MAX(v1.val) AS a FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 WHERE ((l.parent_id), (i.id)) IN ((?,?)) GROUP BY l.parent_id, i.id [Int(0), Int(1)]
-- > chunk-units: SELECT UNIX_TIMESTAMP(l.parent_id), UNIX_TIMESTAMP(i.id), l.parent_id, i.id, MAX(v1.val) AS a FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 WHERE ((l.parent_id), (i.id)) IN ((?,?)) GROUP BY l.parent_id, i.id ORDER BY UNIX_TIMESTAMP(l.parent_id), UNIX_TIMESTAMP(i.id) [Int(0), Int(1)]
-- > refresh: SELECT UNIX_TIMESTAMP(l.parent_id) AS `_lv_ts0`, UNIX_TIMESTAMP(i.id) AS `_lv_ts1`, UNIX_TIMESTAMP(MAX(v1.val)) AS `_lv_ts2`, l.parent_id, i.id, MAX(v1.val) AS a FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 WHERE (((l.parent_id), (i.id)) IN ((?,?),(?,?)) OR ((l.parent_id) IS NULL AND (i.id) <=> ?) OR ((l.parent_id) BETWEEN ? - INTERVAL 1 HOUR AND ? + INTERVAL 1 HOUR AND CAST((l.parent_id) AS DATETIME(6)) = ? AND (i.id) BETWEEN ? - INTERVAL 1 HOUR AND ? + INTERVAL 1 HOUR AND CAST((i.id) AS DATETIME(6)) = ?) OR ((l.parent_id) <=> ? AND (i.id) <=> ?)) GROUP BY l.parent_id, i.id [Int(0), Int(1), Int(10), Int(11), Int(21), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:01'"), Date("'2024-01-02 03:04:01'"), Date("'2024-01-02 03:04:01'"), Time("'001:02:00.000005'"), Time("'001:02:01.000005'")]
-- > chunk-units: SELECT UNIX_TIMESTAMP(l.parent_id), UNIX_TIMESTAMP(i.id), l.parent_id, i.id, MAX(v1.val) AS a FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 WHERE (((l.parent_id), (i.id)) IN ((?,?),(?,?)) OR ((l.parent_id) IS NULL AND (i.id) <=> ?) OR ((l.parent_id) BETWEEN ? - INTERVAL 1 HOUR AND ? + INTERVAL 1 HOUR AND CAST((l.parent_id) AS DATETIME(6)) = ? AND (i.id) BETWEEN ? - INTERVAL 1 HOUR AND ? + INTERVAL 1 HOUR AND CAST((i.id) AS DATETIME(6)) = ?) OR ((l.parent_id) <=> ? AND (i.id) <=> ?)) GROUP BY l.parent_id, i.id ORDER BY UNIX_TIMESTAMP(l.parent_id), UNIX_TIMESTAMP(i.id) [Int(0), Int(1), Int(10), Int(11), Int(21), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:01'"), Date("'2024-01-02 03:04:01'"), Date("'2024-01-02 03:04:01'"), Time("'001:02:00.000005'"), Time("'001:02:01.000005'")]
-- > partial: SELECT UNIX_TIMESTAMP(l.parent_id) AS `_lv_ts0`, UNIX_TIMESTAMP(i.id) AS `_lv_ts1`, UNIX_TIMESTAMP(MAX(v1.val)) AS `_lv_ts2`, l.parent_id, i.id, MAX(v1.val) AS a FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 WHERE (i.id) IN (?) GROUP BY l.parent_id, i.id [Int(0)]
-- > units: SELECT UNIX_TIMESTAMP(l.parent_id), UNIX_TIMESTAMP(i.id), l.parent_id, i.id, MAX(v1.val) AS a FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 GROUP BY l.parent_id, i.id ORDER BY UNIX_TIMESTAMP(l.parent_id), UNIX_TIMESTAMP(i.id)
-- > units: SELECT CAST(l.parent_id AS CHAR), CAST(i.id AS CHAR), l.parent_id, i.id, MAX(v1.val) AS a FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 GROUP BY l.parent_id, i.id ORDER BY CAST(l.parent_id AS CHAR), CAST(i.id AS CHAR)
CREATE VIEW v AS SELECT l.child_id, MAX(v.val) AS m FROM item_links l JOIN items i ON i.id = l.parent_id JOIN item_values v ON v.item_id = i.id AND v.key_id IN (3, 4) GROUP BY l.child_id
-- = Grouped build=c0b10dbc0f4634b4 refresh=a8ed93e48a750474 chunk-units=15aa7f04fcd434be units=b54e881b8480d6eb lookup=9071e97c77e15648 combination=1a44266921c2016f hop=d71a884d2fba0b57 seed=232f4aece6a1339d
-- > build: SELECT l.child_id, MAX(v.val) AS m FROM item_links l JOIN items i ON i.id = l.parent_id JOIN item_values v ON v.item_id = i.id AND v.key_id IN (3, 4) GROUP BY l.child_id
-- > refresh: SELECT l.child_id, MAX(v.val) AS m FROM item_links l JOIN items i ON i.id = l.parent_id JOIN item_values v ON v.item_id = i.id AND v.key_id IN (3, 4) WHERE (l.child_id) IN (?) GROUP BY l.child_id [Int(0)]
-- > chunk-units: SELECT l.child_id, l.child_id, MAX(v.val) AS m FROM item_links l JOIN items i ON i.id = l.parent_id JOIN item_values v ON v.item_id = i.id AND v.key_id IN (3, 4) WHERE (l.child_id) IN (?) GROUP BY l.child_id ORDER BY l.child_id [Int(0)]
-- > refresh: SELECT l.child_id, MAX(v.val) AS m FROM item_links l JOIN items i ON i.id = l.parent_id JOIN item_values v ON v.item_id = i.id AND v.key_id IN (3, 4) WHERE ((l.child_id) IN (?,?,?) OR ((l.child_id) IS NULL) OR ((l.child_id) <=> ?)) GROUP BY l.child_id [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > chunk-units: SELECT l.child_id, l.child_id, MAX(v.val) AS m FROM item_links l JOIN items i ON i.id = l.parent_id JOIN item_values v ON v.item_id = i.id AND v.key_id IN (3, 4) WHERE ((l.child_id) IN (?,?,?) OR ((l.child_id) IS NULL) OR ((l.child_id) <=> ?)) GROUP BY l.child_id ORDER BY l.child_id [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > refresh: SELECT l.child_id, MAX(v.val) AS m FROM item_links l JOIN items i ON i.id = l.parent_id JOIN item_values v ON v.item_id = i.id AND v.key_id IN (3, 4) WHERE ((l.child_id) BETWEEN 1 AND 5 OR (l.child_id) IN (9)) GROUP BY l.child_id []
-- > chunk-units: SELECT l.child_id, l.child_id, MAX(v.val) AS m FROM item_links l JOIN items i ON i.id = l.parent_id JOIN item_values v ON v.item_id = i.id AND v.key_id IN (3, 4) WHERE ((l.child_id) BETWEEN 1 AND 5 OR (l.child_id) IN (9)) GROUP BY l.child_id ORDER BY l.child_id []
-- > units: SELECT l.child_id, l.child_id, MAX(v.val) AS m FROM item_links l JOIN items i ON i.id = l.parent_id JOIN item_values v ON v.item_id = i.id AND v.key_id IN (3, 4) GROUP BY l.child_id ORDER BY l.child_id
-- > build: SELECT UNIX_TIMESTAMP(l.child_id) AS `_lv_ts0`, UNIX_TIMESTAMP(MAX(v.val)) AS `_lv_ts1`, l.child_id, MAX(v.val) AS m FROM item_links l JOIN items i ON i.id = l.parent_id JOIN item_values v ON v.item_id = i.id AND v.key_id IN (3, 4) GROUP BY l.child_id
-- > refresh: SELECT UNIX_TIMESTAMP(l.child_id) AS `_lv_ts0`, UNIX_TIMESTAMP(MAX(v.val)) AS `_lv_ts1`, l.child_id, MAX(v.val) AS m FROM item_links l JOIN items i ON i.id = l.parent_id JOIN item_values v ON v.item_id = i.id AND v.key_id IN (3, 4) WHERE (l.child_id) IN (?) GROUP BY l.child_id [Int(0)]
-- > chunk-units: SELECT UNIX_TIMESTAMP(l.child_id), l.child_id, MAX(v.val) AS m FROM item_links l JOIN items i ON i.id = l.parent_id JOIN item_values v ON v.item_id = i.id AND v.key_id IN (3, 4) WHERE (l.child_id) IN (?) GROUP BY l.child_id ORDER BY UNIX_TIMESTAMP(l.child_id) [Int(0)]
-- > units: SELECT UNIX_TIMESTAMP(l.child_id), l.child_id, MAX(v.val) AS m FROM item_links l JOIN items i ON i.id = l.parent_id JOIN item_values v ON v.item_id = i.id AND v.key_id IN (3, 4) GROUP BY l.child_id ORDER BY UNIX_TIMESTAMP(l.child_id)
-- > units: SELECT CAST(l.child_id AS CHAR), l.child_id, MAX(v.val) AS m FROM item_links l JOIN items i ON i.id = l.parent_id JOIN item_values v ON v.item_id = i.id AND v.key_id IN (3, 4) GROUP BY l.child_id ORDER BY CAST(l.child_id AS CHAR)
-- > lookup: ("SELECT l.child_id FROM `db`.`item_links` AS `l` WHERE EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `id` UNION ALL SELECT CAST(? AS SIGNED)) AS `i` WHERE (i.id = l.parent_id) AND EXISTS (SELECT 1 FROM `db`.`item_values` AS `v` WHERE (v.item_id = i.id) AND (v.key_id IN (3, 4))))", [Int(100), Int(100)])
-- > lookup: SELECT l.child_id FROM `db`.`item_links` AS `l` WHERE EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `id` UNION ALL SELECT CAST(? AS SIGNED) UNION ALL SELECT CAST(? AS SIGNED)) AS `i` WHERE (i.id = l.parent_id) AND EXISTS (SELECT 1 FROM `db`.`item_values` AS `v` WHERE (v.item_id = i.id) AND (v.key_id IN (3, 4))))
-- > lookup: ("SELECT l.child_id FROM `db`.`item_links` AS `l` WHERE EXISTS (SELECT 1 FROM `db`.`items` AS `i` WHERE (i.id = l.parent_id) AND EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `item_id`, CAST(? AS SIGNED) AS `key_id` UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED)) AS `v` WHERE (v.item_id = i.id) AND (v.key_id IN (3, 4))))", [Int(200), Int(201), Int(200), Int(201)])
-- > lookup: SELECT l.child_id FROM `db`.`item_links` AS `l` WHERE EXISTS (SELECT 1 FROM `db`.`items` AS `i` WHERE (i.id = l.parent_id) AND EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `item_id`, CAST(? AS SIGNED) AS `key_id` UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED) UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED)) AS `v` WHERE (v.item_id = i.id) AND (v.key_id IN (3, 4))))
-- > combination: ("SELECT l.child_id FROM `db`.`item_links` AS `l` WHERE EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `id` UNION ALL SELECT CAST(? AS SIGNED)) AS `i` WHERE (i.id = l.parent_id) AND EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `item_id`, CAST(? AS SIGNED) AS `key_id` UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED)) AS `v` WHERE (v.item_id = i.id) AND (v.key_id IN (3, 4))))", [Int(100), Int(100), Int(200), Int(201), Int(200), Int(201)])
-- > combination: SELECT l.child_id FROM `db`.`item_links` AS `l` WHERE EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `id` UNION ALL SELECT CAST(? AS SIGNED) UNION ALL SELECT CAST(? AS SIGNED)) AS `i` WHERE (i.id = l.parent_id) AND EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `item_id`, CAST(? AS SIGNED) AS `key_id` UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED) UNION ALL SELECT CAST(? AS SIGNED), CAST(? AS SIGNED)) AS `v` WHERE (v.item_id = i.id) AND (v.key_id IN (3, 4))))
-- > hop: SELECT DISTINCT `l`.`parent_id`, l.child_id FROM `db`.`item_links` AS `l` WHERE true AND (`l`.`parent_id`) IN (0,1) []
-- > hop: SELECT 0 AS `__lnk`, `t0`.* FROM (SELECT DISTINCT `l`.`parent_id`, l.child_id FROM `db`.`item_links` AS `l` WHERE true AND ((`l`.`parent_id`) IN (?))) AS `t0` UNION ALL SELECT 1 AS `__lnk`, `t1`.* FROM (SELECT DISTINCT `l`.`parent_id`, l.child_id FROM `db`.`item_links` AS `l` WHERE true AND ((`l`.`parent_id`) IN (?))) AS `t1` [Bytes("0"), Bytes("1")]
-- > hop: SELECT DISTINCT `i`.`id`, l.child_id FROM `db`.`item_links` AS `l`, `db`.`items` AS `i` WHERE `i`.`id` = `l`.`parent_id` AND (`i`.`id`) IN (0,1) []
-- > hop: SELECT 0 AS `__lnk`, `t0`.* FROM (SELECT DISTINCT `i`.`id`, l.child_id FROM `db`.`item_links` AS `l`, `db`.`items` AS `i` WHERE `i`.`id` = `l`.`parent_id` AND ((`i`.`id`) IN (?))) AS `t0` UNION ALL SELECT 1 AS `__lnk`, `t1`.* FROM (SELECT DISTINCT `i`.`id`, l.child_id FROM `db`.`item_links` AS `l`, `db`.`items` AS `i` WHERE `i`.`id` = `l`.`parent_id` AND ((`i`.`id`) IN (?))) AS `t1` [Bytes("0"), Bytes("1")]
-- > seed: SELECT `item_id`, `key_id`, `item_id`, `item_id`, `key_id` FROM `db`.`item_values` WHERE `item_id` IS NOT NULL AND ((`key_id` IN (3, 4)))
CREATE VIEW v AS SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3
-- = Spj build=3a301dc253625449 refresh=ba6be81ba4007d96 chunk-units=0060cdbca05e87d2 units=6a75e7c2d4ca4e8e keys=fa6e0e19c0ba75cd presence=8a1941d977fa4b2d hop=50b16e32ae35cfbb
-- > build: SELECT o.id, c.name, `c`.`id` AS `_lv_a1_pk0`, `c`.`region_id` AS `_lv_c0` FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3
-- > refresh: SELECT o.id, c.name, `c`.`id` AS `_lv_a1_pk0`, `c`.`region_id` AS `_lv_c0` FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3 WHERE (`o`.`id`) IN (?) [Int(0)]
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3 WHERE (`o`.`id`) IN (?) ORDER BY `o`.`id` [Int(0)]
-- > refresh: SELECT o.id, c.name, `c`.`id` AS `_lv_a1_pk0`, `c`.`region_id` AS `_lv_c0` FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3 WHERE ((`o`.`id`) IN (?,?,?) OR ((`o`.`id`) IS NULL) OR ((`o`.`id`) <=> ?)) [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3 WHERE ((`o`.`id`) IN (?,?,?) OR ((`o`.`id`) IS NULL) OR ((`o`.`id`) <=> ?)) ORDER BY `o`.`id` [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > refresh: SELECT o.id, c.name, `c`.`id` AS `_lv_a1_pk0`, `c`.`region_id` AS `_lv_c0` FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3 WHERE ((`o`.`id`) BETWEEN 1 AND 5 OR (`o`.`id`) IN (9)) []
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3 WHERE ((`o`.`id`) BETWEEN 1 AND 5 OR (`o`.`id`) IN (9)) ORDER BY `o`.`id` []
-- > units: SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3 ORDER BY `o`.`id`
-- > refresh: SELECT o.id, c.name, `c`.`id` AS `_lv_a1_pk0`, `c`.`region_id` AS `_lv_c0` FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3 WHERE ((`o`.`id`) IN (?,?) OR ((`o`.`id`) IS NULL) OR ((`o`.`id`) BETWEEN ? - INTERVAL 1 HOUR AND ? + INTERVAL 1 HOUR AND CAST((`o`.`id`) AS DATETIME(6)) = ?) OR ((`o`.`id`) <=> ?)) [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > chunk-units: SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3 WHERE ((`o`.`id`) IN (?,?) OR ((`o`.`id`) IS NULL) OR ((`o`.`id`) BETWEEN ? - INTERVAL 1 HOUR AND ? + INTERVAL 1 HOUR AND CAST((`o`.`id`) AS DATETIME(6)) = ?) OR ((`o`.`id`) <=> ?)) ORDER BY `o`.`id` [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > units: SELECT DISTINCT CAST(`o`.`id` AS CHAR) FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3 ORDER BY CAST(`o`.`id` AS CHAR)
-- > keys: SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3 WHERE (`c`.`id`) IN (?) [Int(0)]
-- > keys: SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3 WHERE ((`c`.`id`) IN (?,?,?) OR ((`c`.`id`) IS NULL) OR ((`c`.`id`) <=> ?)) [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > keys: SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3 WHERE ((`c`.`id`) BETWEEN 1 AND 5 OR (`c`.`id`) IN (9)) []
-- > presence: SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3 WHERE `c`.`region_id` = 7
-- > hop: SELECT DISTINCT `o`.`customer_id`, `o`.`id` FROM `db`.`orders` AS `o` WHERE true AND (`o`.`customer_id`) IN (0,1) []
-- > hop: SELECT 0 AS `__lnk`, `t0`.* FROM (SELECT DISTINCT `o`.`customer_id`, `o`.`id` FROM `db`.`orders` AS `o` WHERE true AND ((`o`.`customer_id`) IN (?))) AS `t0` UNION ALL SELECT 1 AS `__lnk`, `t1`.* FROM (SELECT DISTINCT `o`.`customer_id`, `o`.`id` FROM `db`.`orders` AS `o` WHERE true AND ((`o`.`customer_id`) IN (?))) AS `t1` [Bytes("0"), Bytes("1")]
CREATE VIEW v AS SELECT id, v FROM gen_t WHERE v > 3
-- = Spj build=e05fabe46894eff0 refresh=bf59511d440b5a8e chunk-units=ad0952123454d033 units=4760e6496d3b430f
-- > build: SELECT id, (CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) AS `v` FROM gen_t WHERE (CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) > 3
-- > refresh: SELECT id, (CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) AS `v` FROM gen_t WHERE ((CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) > 3) AND ((`gen_t`.`id`) IN (?)) [Int(0)]
-- > chunk-units: SELECT DISTINCT `gen_t`.`id` FROM gen_t WHERE ((CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) > 3) AND ((`gen_t`.`id`) IN (?)) ORDER BY `gen_t`.`id` [Int(0)]
-- > refresh: SELECT id, (CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) AS `v` FROM gen_t WHERE ((CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) > 3) AND (((`gen_t`.`id`) IN (?,?,?) OR ((`gen_t`.`id`) IS NULL) OR ((`gen_t`.`id`) <=> ?))) [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > chunk-units: SELECT DISTINCT `gen_t`.`id` FROM gen_t WHERE ((CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) > 3) AND (((`gen_t`.`id`) IN (?,?,?) OR ((`gen_t`.`id`) IS NULL) OR ((`gen_t`.`id`) <=> ?))) ORDER BY `gen_t`.`id` [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > refresh: SELECT id, (CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) AS `v` FROM gen_t WHERE ((CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) > 3) AND (((`gen_t`.`id`) BETWEEN 1 AND 5 OR (`gen_t`.`id`) IN (9))) []
-- > chunk-units: SELECT DISTINCT `gen_t`.`id` FROM gen_t WHERE ((CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) > 3) AND (((`gen_t`.`id`) BETWEEN 1 AND 5 OR (`gen_t`.`id`) IN (9))) ORDER BY `gen_t`.`id` []
-- > units: SELECT DISTINCT `gen_t`.`id` FROM gen_t WHERE (CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) > 3 ORDER BY `gen_t`.`id`
-- > build: SELECT UNIX_TIMESTAMP(id) AS `_lv_ts0`, UNIX_TIMESTAMP((CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED))) AS `_lv_ts1`, id, (CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) AS `v` FROM gen_t WHERE (CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) > 3
-- > refresh: SELECT UNIX_TIMESTAMP(id) AS `_lv_ts0`, UNIX_TIMESTAMP((CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED))) AS `_lv_ts1`, id, (CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) AS `v` FROM gen_t WHERE ((CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) > 3) AND ((`gen_t`.`id`) IN (?)) [Int(0)]
-- > chunk-units: SELECT DISTINCT UNIX_TIMESTAMP(id) FROM gen_t WHERE ((CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) > 3) AND ((`gen_t`.`id`) IN (?)) ORDER BY UNIX_TIMESTAMP(id) [Int(0)]
-- > units: SELECT DISTINCT UNIX_TIMESTAMP(id) FROM gen_t WHERE (CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) > 3 ORDER BY UNIX_TIMESTAMP(id)
-- > units: SELECT DISTINCT CAST(`gen_t`.`id` AS CHAR) FROM gen_t WHERE (CAST(LEAST(GREATEST(CAST((`gen_t`.`a` * 2) AS DECIMAL(65,0)), -32768), 32767) AS SIGNED)) > 3 ORDER BY CAST(`gen_t`.`id` AS CHAR)
CREATE VIEW v AS SELECT o.status, COUNT(*) AS n FROM orders o JOIN gen_t g ON g.st = o.customer_id AND g.s = o.note GROUP BY o.status
-- = Grouped build=a828744c0c5aa078 refresh=c3d98e82be4d3d17 chunk-units=e234473ff0eb6521 units=b82b8f1c8446332d lookup=a167c6e3fc831988 derive=429116a994b02116 hop=aa95f3e80c91d195
-- > build: SELECT o.status, COUNT(*) AS n FROM orders o JOIN gen_t g ON g.st = o.customer_id AND g.s = o.note GROUP BY o.status
-- > refresh: SELECT o.status, COUNT(*) AS n FROM orders o JOIN gen_t g ON g.st = o.customer_id AND g.s = o.note WHERE (o.status) IN (?) GROUP BY o.status [Int(0)]
-- > chunk-units: SELECT o.status, o.status, COUNT(*) AS n FROM orders o JOIN gen_t g ON g.st = o.customer_id AND g.s = o.note WHERE (o.status) IN (?) GROUP BY o.status ORDER BY o.status [Int(0)]
-- > refresh: SELECT o.status, COUNT(*) AS n FROM orders o JOIN gen_t g ON g.st = o.customer_id AND g.s = o.note WHERE ((o.status) IN (?,?,?) OR ((o.status) IS NULL) OR ((o.status) <=> ?)) GROUP BY o.status [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > chunk-units: SELECT o.status, o.status, COUNT(*) AS n FROM orders o JOIN gen_t g ON g.st = o.customer_id AND g.s = o.note WHERE ((o.status) IN (?,?,?) OR ((o.status) IS NULL) OR ((o.status) <=> ?)) GROUP BY o.status ORDER BY o.status [Int(0), Int(10), Date("'2024-01-02 03:04:00'"), Time("'001:02:00.000005'")]
-- > refresh: SELECT o.status, COUNT(*) AS n FROM orders o JOIN gen_t g ON g.st = o.customer_id AND g.s = o.note WHERE ((o.status) BETWEEN 1 AND 5 OR (o.status) IN (9)) GROUP BY o.status []
-- > chunk-units: SELECT o.status, o.status, COUNT(*) AS n FROM orders o JOIN gen_t g ON g.st = o.customer_id AND g.s = o.note WHERE ((o.status) BETWEEN 1 AND 5 OR (o.status) IN (9)) GROUP BY o.status ORDER BY o.status []
-- > units: SELECT o.status, o.status, COUNT(*) AS n FROM orders o JOIN gen_t g ON g.st = o.customer_id AND g.s = o.note GROUP BY o.status ORDER BY o.status
-- > build: SELECT UNIX_TIMESTAMP(o.status) AS `_lv_ts0`, UNIX_TIMESTAMP(COUNT(*)) AS `_lv_ts1`, o.status, COUNT(*) AS n FROM orders o JOIN gen_t g ON g.st = o.customer_id AND g.s = o.note GROUP BY o.status
-- > refresh: SELECT UNIX_TIMESTAMP(o.status) AS `_lv_ts0`, UNIX_TIMESTAMP(COUNT(*)) AS `_lv_ts1`, o.status, COUNT(*) AS n FROM orders o JOIN gen_t g ON g.st = o.customer_id AND g.s = o.note WHERE (o.status) IN (?) GROUP BY o.status [Int(0)]
-- > chunk-units: SELECT UNIX_TIMESTAMP(o.status), o.status, COUNT(*) AS n FROM orders o JOIN gen_t g ON g.st = o.customer_id AND g.s = o.note WHERE (o.status) IN (?) GROUP BY o.status ORDER BY UNIX_TIMESTAMP(o.status) [Int(0)]
-- > units: SELECT UNIX_TIMESTAMP(o.status), o.status, COUNT(*) AS n FROM orders o JOIN gen_t g ON g.st = o.customer_id AND g.s = o.note GROUP BY o.status ORDER BY UNIX_TIMESTAMP(o.status)
-- > units: SELECT CAST(o.status AS CHAR), o.status, COUNT(*) AS n FROM orders o JOIN gen_t g ON g.st = o.customer_id AND g.s = o.note GROUP BY o.status ORDER BY CAST(o.status AS CHAR)
-- > lookup: ("SELECT o.status FROM `db`.`orders` AS `o` WHERE EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `a`, CAST(UNHEX(?) AS CHAR CHARACTER SET latin1) COLLATE latin1_bin AS `s`, CAST(? AS SIGNED) AS `st` UNION ALL SELECT CAST(? AS SIGNED), CAST(UNHEX(?) AS CHAR CHARACTER SET latin1) COLLATE latin1_bin, CAST(? AS SIGNED)) AS `g` WHERE (g.st = o.customer_id) AND (g.s = o.note))", [Int(100), Int(101), Int(102), Int(100), Int(101), Int(102)])
-- > lookup: SELECT o.status FROM `db`.`orders` AS `o` WHERE EXISTS (SELECT 1 FROM (SELECT CAST(? AS SIGNED) AS `a`, CAST(UNHEX(?) AS CHAR CHARACTER SET latin1) COLLATE latin1_bin AS `s`, CAST(? AS SIGNED) AS `st` UNION ALL SELECT CAST(? AS SIGNED), CAST(UNHEX(?) AS CHAR CHARACTER SET latin1) COLLATE latin1_bin, CAST(? AS SIGNED) UNION ALL SELECT CAST(? AS SIGNED), CAST(UNHEX(?) AS CHAR CHARACTER SET latin1) COLLATE latin1_bin, CAST(? AS SIGNED)) AS `g` WHERE (g.st = o.customer_id) AND (g.s = o.note))
-- > derive: SELECT `_lv_d`.`a`, `_lv_d`.`s`, (CAST(LEAST(GREATEST(CAST((`_lv_d`.`a` % 10) AS DECIMAL(65,0)), -2147483648), 2147483647) AS SIGNED)) FROM (SELECT CAST(? AS SIGNED) AS `a`, CAST(UNHEX(?) AS CHAR CHARACTER SET latin1) COLLATE latin1_bin AS `s` UNION ALL SELECT CAST(? AS SIGNED), CAST(UNHEX(?) AS CHAR CHARACTER SET latin1) COLLATE latin1_bin) AS `_lv_d` / SELECT `_lv_d`.`a`, `_lv_d`.`s`, (CAST(LEAST(GREATEST(CAST((`_lv_d`.`a` % 10) AS DECIMAL(65,0)), -2147483648), 2147483647) AS SIGNED)) FROM (SELECT CAST(? AS SIGNED) AS `a`, CAST(UNHEX(?) AS CHAR CHARACTER SET latin1) COLLATE latin1_bin AS `s` UNION ALL SELECT CAST(? AS SIGNED), CAST(UNHEX(?) AS CHAR CHARACTER SET latin1) COLLATE latin1_bin UNION ALL SELECT CAST(? AS SIGNED), CAST(UNHEX(?) AS CHAR CHARACTER SET latin1) COLLATE latin1_bin) AS `_lv_d`
-- > hop: SELECT DISTINCT `o`.`customer_id`, o.status FROM `db`.`orders` AS `o` WHERE true AND (`o`.`customer_id`) IN (0,1) []
-- > hop: SELECT 0 AS `__lnk`, `t0`.* FROM (SELECT DISTINCT `o`.`customer_id`, o.status FROM `db`.`orders` AS `o` WHERE true AND ((`o`.`customer_id`) IN (?))) AS `t0` UNION ALL SELECT 1 AS `__lnk`, `t1`.* FROM (SELECT DISTINCT `o`.`customer_id`, o.status FROM `db`.`orders` AS `o` WHERE true AND ((`o`.`customer_id`) IN (?))) AS `t1` [Bytes("0"), Bytes("1")]
-- five tables looked up together
CREATE TABLE a1 (id INT PRIMARY KEY, k INT, x VARCHAR(5))
CREATE TABLE a2 (id INT PRIMARY KEY, k INT, x VARCHAR(5))
CREATE TABLE a3 (id INT PRIMARY KEY, k INT, x VARCHAR(5))
CREATE TABLE a4 (id INT PRIMARY KEY, k INT, x VARCHAR(5))
CREATE TABLE a5 (id INT PRIMARY KEY, k INT, x VARCHAR(5))
CREATE VIEW v AS SELECT a1.x, COUNT(*) AS n FROM a1 JOIN a2 ON a2.k = a1.k LEFT JOIN a3 ON a3.k = a2.k AND a3.x <> 'no' JOIN a4 ON a4.k = a1.k WHERE a2.x > 'b' AND EXISTS (SELECT 1 FROM a5 WHERE a5.k = a4.k) GROUP BY a1.x
-- = Grouped build=bb2d60adc6f13fac refresh=57d7870c912f4056 chunk-units=56edebf1f2396dde units=1459491f1079baa1 lookup=4b52ce6d5dcf8bd8 combination=afe845b62953b650 hop=0fbdffc40291583b
CREATE VIEW v AS SELECT r.x, COUNT(*) AS n FROM a1 r JOIN a2 s ON s.k = r.k LEFT JOIN a3 t ON t.k = s.k WHERE r.id NOT IN (SELECT u.k FROM a4 u, a5 w WHERE w.k = u.k) GROUP BY r.x
-- = Grouped build=d9200ded54b0478e refresh=82c06cf287539795 chunk-units=122bc51bbc729922 units=547f8d42381f8712 lookup=6413da70395ed66f combination=afb0ace095de3242 hop=5dbb1c22f66df86e
-- docs/views.md
CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, status VARCHAR(20), total DECIMAL(10,2), note TEXT)
CREATE VIEW v AS SELECT customer_id, SUM(total) AS total, COUNT(*) AS n FROM orders GROUP BY customer_id
-- = Grouped build=4e097970b1bf2d55 refresh=e165ee8176ecd1c6 chunk-units=ee995ce0cc23d976 units=650607d46421a04c
CREATE VIEW paid_orders AS SELECT id, total FROM orders WHERE status = 'paid'
-- = Spj build=18d7e8ef0733ac3b refresh=62a59e634a81de11 chunk-units=f0dd6ebb89418887 units=070fde1e850f95eb
CREATE VIEW v AS SELECT id, total, status FROM orders
-- = Spj build=199cec7d36a0da14 refresh=cc3a16ed8674ea70 chunk-units=903bb4fe2aa98ddc units=7ad9676d729b58a0
CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50), region_id INT, FOREIGN KEY (region_id) REFERENCES regions (id) ON DELETE SET NULL)
CREATE TABLE regions (id INT PRIMARY KEY, name VARCHAR(50))
CREATE VIEW v_cust AS SELECT c.id, c.name, COUNT(*) AS n FROM orders o␊  JOIN customers c ON c.id = o.customer_id GROUP BY c.id, c.name
-- = Grouped build=5e56a5e96fe7c613 refresh=fff651ce3c610c6b chunk-units=05888472d65a4281 units=29dd24ee772135bf seed=6543314fe8388aec
CREATE TABLE order_items (order_id INT NOT NULL, line INT NOT NULL, qty INT, price DECIMAL(10,2), PRIMARY KEY (order_id, line), FOREIGN KEY (order_id) REFERENCES orders (id) ON DELETE CASCADE)
CREATE VIEW v AS SELECT o.id, COUNT(i.order_id) AS n␊  FROM orders o LEFT JOIN order_items i ON i.order_id = o.id␊ GROUP BY o.id␊HAVING COUNT(i.order_id) = 0
-- = Grouped build=44e5f205bd57f5b6 refresh=1d29e0bd284bbf19 chunk-units=f6015860f8135235 units=8d5c1d01eed799b5
CREATE VIEW v AS SELECT o.id, SUM(i.qty * i.price) AS total FROM orders o LEFT JOIN order_items i ON i.order_id = o.id GROUP BY o.id
-- = Grouped build=12f23cb10f2d62f0 refresh=da905488e93a0cfe chunk-units=b8cb86fc81bc8584 units=d64677d8318717d0
CREATE TABLE items (id INT PRIMARY KEY, kind_id INT, owner_id INT, status VARCHAR(10), qty INT, s INT, a INT, amount DECIMAL(12,2), grp INT, doc JSON, extra INT)
CREATE VIEW item_totals AS SELECT owner_id, SUM(amount) AS total FROM items GROUP BY owner_id
-- = Grouped build=ece438028f29478a refresh=9866f2f98f1722af chunk-units=a603181f065f404a units=a24f4b252c0ae809
-- examples/throughput.rs
CREATE TABLE orders (id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, customer_id INT NOT NULL, status VARCHAR(16) NOT NULL, amount DECIMAL(12,2) NOT NULL, rev BIGINT NOT NULL DEFAULT 0, note VARCHAR(64) NULL, KEY (customer_id), KEY (status)) ENGINE=InnoDB
CREATE VIEW v AS SELECT id, customer_id, status, amount, rev FROM orders
-- = Spj build=c90b8e9ee0e081ce refresh=de56070d5b4e8432 chunk-units=903bb4fe2aa98ddc units=7ad9676d729b58a0
CREATE TABLE order_items (id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, order_id BIGINT NOT NULL, product_id INT NOT NULL, qty INT NOT NULL, price DECIMAL(10,2) NOT NULL, rev BIGINT NOT NULL DEFAULT 0, KEY (order_id), KEY (product_id)) ENGINE=InnoDB
CREATE VIEW v AS SELECT order_id, COUNT(*) AS n_items, SUM(qty) AS qty, SUM(qty * price) AS total, MAX(rev) AS max_rev FROM order_items GROUP BY order_id
-- = Grouped build=54348cdbcec093ac refresh=9c608f8bb1ae5908 chunk-units=0adc345bf5c0ce51 units=a9c0f2f9dde567d7
CREATE VIEW v AS SELECT id, customer_id, status, amount, rev FROM orders WHERE status <> 'cancelled'
-- = Spj build=6ddeae8c4bd52b0c refresh=6dd7cefc0c450f10 chunk-units=8d867a3c54d0d1c8 units=f58c6de15ba6e7c5
CREATE TABLE customers (id INT NOT NULL PRIMARY KEY, name VARCHAR(64) NOT NULL, tier TINYINT NOT NULL, rev BIGINT NOT NULL DEFAULT 0, visits INT NOT NULL DEFAULT 0) ENGINE=InnoDB
CREATE VIEW v AS SELECT o.id AS order_id, i.id AS item_id, o.status, o.rev AS order_rev, c.name AS customer,␊                        i.product_id, i.qty, i.price, i.rev AS item_rev␊                 FROM orders o JOIN order_items i ON i.order_id = o.id JOIN customers c ON c.id = o.customer_id
-- = Spj build=02bc2b60ea0c8189 refresh=6447965cef3b7d73 chunk-units=544cba95e98fec91 units=f2c8c53bea877066 keys=d2277293001bf851 hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT o.id, o.status, o.amount, c.id AS customer_id, c.name AS customer, c.tier, c.rev AS c_rev␊                 FROM orders o JOIN customers c ON c.id = o.customer_id
-- = Spj build=272c27f71acfe7fe refresh=bc7507ea4669bfa9 chunk-units=6b1ad5f432d1178d units=ed8c595b829baa02 keys=2dee7bc28612b26d hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT product_id, COUNT(*) AS n_items, SUM(qty) AS qty, SUM(qty * price) AS revenue FROM order_items GROUP BY product_id
-- = Grouped build=677e386a8393cff8 refresh=5f52e6fd07a9185b chunk-units=d995b8db57bcccd6 units=7ba1672529b6c976
CREATE VIEW v AS SELECT order_id, COUNT(*) AS n_items, SUM(qty * price) AS total FROM order_items GROUP BY order_id
-- = Grouped build=3de0f6287617d4ec refresh=4542705c67185582 chunk-units=fdbbbe91e7a48836 units=73350927dd0a18d4
CREATE VIEW v AS SELECT DISTINCT customer_id, status FROM orders
-- = Grouped build=b8febb579769ca66 refresh=01527db319aa63fb chunk-units=1f3a58f77be97e5d units=9563d26488217f10
CREATE VIEW v AS SELECT customer_id, status, COUNT(*) AS n FROM orders GROUP BY customer_id, status
-- = Grouped build=a69b42fe973147d8 refresh=61a1422c72d7911d chunk-units=6decca9123bb68f0 units=1bb085df8dd6f377
CREATE VIEW v AS SELECT customer_id, status, SUM(amount) AS total FROM orders GROUP BY customer_id, status
-- = Grouped build=9716a56a2412176d refresh=21f281bce8f482d9 chunk-units=55b0d6788cb42d7f units=f18bf192701db59c
-- src/access/tests.rs
CREATE VIEW v AS SELECT i.id FROM items i
-- = Spj build=4e16d186f3497ff3 refresh=3b8b3d1d8a3b1bdc chunk-units=aeaa0533a032bab7 units=b9dae941455c32f8
CREATE TABLE item_links (child_id INT NOT NULL, parent_id INT NOT NULL, PRIMARY KEY (child_id, parent_id))
CREATE TABLE kinds (id INT PRIMARY KEY, name VARCHAR(20))
CREATE VIEW v AS SELECT i.id, k.name, l.parent_id FROM items i LEFT JOIN kinds k ON k.id = i.kind_id LEFT JOIN item_links l ON l.parent_id = k.id
-- = Spj build=7944bf9aa87d0abe refresh=229309018ec62b73 chunk-units=a70054b9538ca151 units=c463fecaae9c3979 keys=e52b397656aab92e hop=f3012a15587e12f3
CREATE VIEW v AS SELECT DISTINCT kind_id FROM items
-- = Grouped build=ba507d379bd66cb0 refresh=e0fcf5934668c064 chunk-units=87150de5790ee11c units=3c045133bcf8aa3e
CREATE VIEW v AS SELECT i.id, i.kind_id FROM items i WHERE i.kind_id = 3
-- = Spj build=6b50563d68ddc6c7 refresh=87aaa046686f9e8f chunk-units=24a0ab0b51754295 units=623fe92d919bac3f
CREATE VIEW v AS SELECT i.id, i.kind_id FROM items i WHERE i.kind_id = 4
-- = Spj build=29f7b1c532643c46 refresh=c198d5abfbad6e8b chunk-units=bb0d9df276b93d5f units=e8b8e732c14f6bc6
CREATE VIEW v AS SELECT i.id, k.name FROM items i JOIN kinds k ON k.id = i.kind_id
-- = Spj build=16f0688c472bfb5b refresh=fa2281730dddda10 chunk-units=64f532a0da842349 units=4b46b8f2d74d5125 keys=64118db5c35683cb hop=f3012a15587e12f3
CREATE TABLE item_values (item_id INT NOT NULL, key_id INT NOT NULL, scope_id INT NOT NULL, val VARCHAR(20), note VARCHAR(20), PRIMARY KEY (item_id, key_id, scope_id), FOREIGN KEY (item_id) REFERENCES items (id) ON DELETE CASCADE)
CREATE VIEW v AS SELECT i.id, v.key_id, MAX(v.val) n FROM items i JOIN item_values v ON v.item_id = i.id AND v.key_id = i.kind_id GROUP BY i.id, v.key_id
-- = Grouped build=e4e5e66e101dbb5d refresh=9a575bd7503d013d chunk-units=f1e52cd6b19d48ea units=1ef6ed63c8e8eef5
CREATE VIEW v AS SELECT i.id, k.name, COUNT(*) n FROM items i JOIN kinds k ON k.id = i.kind_id GROUP BY i.id, k.name
-- = Grouped build=cfe40e0e9d20e4c6 refresh=578a6e18d5fd46a6 chunk-units=7d1a780b2c5d4942 units=b049d1053c6bc577 lookup=763e6a6ba7e83d5d hop=b61d8ac6523379c6
CREATE TABLE owners (id INT PRIMARY KEY, name VARCHAR(20))
CREATE VIEW v AS SELECT i.id, k.name, MAX(o.name) n FROM items i JOIN kinds k ON k.id = i.kind_id JOIN owners o ON o.id = i.owner_id GROUP BY i.id, k.name
-- = Grouped build=06029251987367e4 refresh=df5eeb1ea52d6624 chunk-units=ed37439e9d5a7dbc units=5058735ed7f791d7 lookup=05d8dce51ffa85a1 combination=ba2d96d17df3bae1 hop=5448e1113cc96095
CREATE VIEW v AS SELECT i.id FROM items i LEFT JOIN kinds k ON k.id = i.kind_id WHERE k.id IS NULL
-- = Spj build=2d6b39cc9edeb533 refresh=64686445b5fe537e chunk-units=5d34cab691ea826d units=1def43172466d5c6 lookup=83cab23737cc97d5 hop=f3012a15587e12f3
CREATE VIEW v AS SELECT COUNT(*) FROM items
-- = Global build=20627ced7d889e6b
CREATE VIEW v AS SELECT id, kind_id, ROW_NUMBER() OVER (PARTITION BY kind_id ORDER BY id) rn FROM items
-- = Grouped build=238d344d415909cf refresh=a642b72241bf6277 chunk-units=d288de6285eda904 units=c959608501795131
CREATE VIEW v AS SELECT i.id, v.item_id, v.key_id, v.val FROM items i JOIN item_values v ON v.item_id = i.id
-- = Spj build=45bf563590602ac3 refresh=d87e6a9433957e07 chunk-units=6781c6d7dbb1abf8 units=e21b1bb9c7bf8cfe
CREATE VIEW v AS SELECT i.id, l.child_id FROM items i JOIN item_links l ON l.parent_id = i.kind_id
-- = Spj build=52a7c4cc1d45792a refresh=dfda6ee71872cfbe chunk-units=5ce1d624b98442bc units=7e5e669e956a54f0 keys=ddd1136d134818cf hop=f3012a15587e12f3
CREATE VIEW v AS SELECT i.id, MAX(o.name) n FROM items i JOIN item_links l ON l.parent_id = i.kind_id JOIN owners o ON o.id = l.child_id GROUP BY i.id
-- = Grouped build=f0ed3e8f0220a22e refresh=57da55d05d76dced chunk-units=6f786af679204a73 units=3cf77ec101ba7ffd lookup=2fdca2631eb5bff5 combination=f9958edeb4a82198 hop=5de29e3089c3865c
CREATE VIEW v AS SELECT i.id, MAX(o.name) n FROM items i JOIN item_values v ON v.item_id = i.id JOIN item_links l ON l.child_id = v.key_id JOIN owners o ON o.id = l.parent_id GROUP BY i.id
-- = Grouped build=61031135a0052eae refresh=d6a6a6feb7a13cd9 chunk-units=9da9a87e418c9ac4 units=40a89c1b9d13be14 lookup=27d3a7c03e61ecef combination=5598259cba5b1af5 hop=215c4e9ff24d4a26
CREATE VIEW v AS SELECT i.id, l.child_id, o.name FROM items i JOIN item_links l ON l.parent_id = i.kind_id JOIN owners o ON o.id = i.owner_id
-- = Spj build=e5c57c770993bece refresh=fc9231164f74664f chunk-units=76c221d26c3e5900 units=c62d76a8cb2986e2 keys=1e2bf2a7b1f68b95 hop=cc8e8fd3a6a650bf
CREATE VIEW v AS SELECT i.id, l.child_id FROM items i LEFT JOIN item_links l ON l.parent_id = i.kind_id
-- = Spj build=d09225b6a7a7aaa0 refresh=384b836e78ee5712 chunk-units=377527304b851303 units=2bacd55352bf530e keys=5dbecc0c79680a1c hop=f3012a15587e12f3
CREATE VIEW v AS SELECT i.id FROM items i WHERE i.id NOT IN (SELECT id FROM kinds k)
-- = Spj build=0786a35b5cfc3275 refresh=cb8971520278bec7 chunk-units=2428d7cecadf32f1 units=f878e6a64669d1bb
CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(20), grp INT, status VARCHAR(10), score INT, s INT, extra INT)
CREATE TABLE links (id INT PRIMARY KEY, entity_id INT, item_id INT, ref INT, gid INT NOT NULL, pos INT NOT NULL, tag VARCHAR(10), w INT, FOREIGN KEY (entity_id) REFERENCES entities (id) ON DELETE CASCADE)
CREATE VIEW v AS SELECT e.id FROM entities e JOIN links l ON l.ref = e.id
-- = Spj build=df12931b9ba1fa53 refresh=0f76c6a3abaaee3a chunk-units=db35ca15d67fca09 units=79098fa8b86771c1 seed=450b857e34f05b27
CREATE VIEW v AS SELECT i.id, l.child_id, o.name FROM items i JOIN item_links l ON l.parent_id IN (i.kind_id) JOIN owners o ON o.id IN (i.owner_id)
-- = Spj build=4c3eef791c463928 refresh=94049645dea77bfe chunk-units=353e3b5e59a63eda units=129f82c6b6c117ff keys=fab54f2df9c25d2f hop=cc8e8fd3a6a650bf
CREATE VIEW v AS SELECT i.id, l.child_id, o.name FROM items i JOIN item_links l ON i.kind_id = l.parent_id JOIN owners o ON i.owner_id = o.id
-- = Spj build=fc21133540b06e1b refresh=1d1f060c4d7b3deb chunk-units=1f7defde7b261355 units=2cfa7a134be77ff9 keys=cdbff6952da30c58 hop=cc8e8fd3a6a650bf
CREATE VIEW v AS SELECT i.id, l.child_id, o.name FROM items i, item_links l, owners o WHERE l.parent_id = i.kind_id AND o.id = i.owner_id
-- = Spj build=19e5f3ead49e077f refresh=a3d97a475ed21ce3 chunk-units=f8e27642276870fe units=60c2bdabdd1ec8a4 keys=171f168dd2abe8a7 hop=cc8e8fd3a6a650bf
CREATE VIEW v AS SELECT i.id, l.child_id, o.name FROM items i, item_links l, owners o WHERE o.id = i.owner_id AND l.parent_id = i.kind_id
-- = Spj build=d8dc940a8526bd59 refresh=bf6c7c314f734c97 chunk-units=604aefa7de082741 units=aee57a51c544ef17 keys=94e58ce492632d7b hop=cc8e8fd3a6a650bf
CREATE VIEW v AS SELECT i.id, MAX(o.name) n, MAX(l.child_id) m FROM items i JOIN item_links l ON l.parent_id = i.kind_id JOIN owners o ON o.id = i.owner_id GROUP BY i.id
-- = Grouped build=9e9df0f153889c74 refresh=bd855686b6bb9148 chunk-units=219a14084594558b units=53e880abeeaf669b lookup=6d5615d64649b944 combination=d59524027b30a296 hop=5448e1113cc96095
CREATE VIEW v AS SELECT i.id, MAX(o.name) n, MAX(l.child_id) m FROM item_links l JOIN items i ON i.kind_id = l.parent_id JOIN owners o ON o.id = i.owner_id GROUP BY i.id
-- = Grouped build=2dc7d7b03584b9ce refresh=d1c4ed9b643f7bb8 chunk-units=89e1b5fad064d8d8 units=bcdd9b48190c4d1d lookup=5318f0ca9a303c96 combination=e11af7f0630e6632 hop=5448e1113cc96095
CREATE VIEW v AS SELECT i.id, MAX(o.name) n, MAX(l.child_id) m FROM owners o JOIN items i ON o.id = i.owner_id JOIN item_links l ON l.parent_id = i.kind_id GROUP BY i.id
-- = Grouped build=6075b6cf84392058 refresh=ef9f21ab8491143f chunk-units=170504b619d20a6b units=dee00fb23079f0c6 lookup=86b5ea0737051afe combination=fba41967e020ebed hop=d7c1324fd291ecd6
CREATE VIEW v AS SELECT v.item_id, v.key_id, v.val FROM item_values v WHERE v.key_id = 7
-- = Spj build=7609171cd471269f refresh=87b64daeef71251e chunk-units=b1dad3c4bd666ef5 units=d6d5c2817b4d9b7d seed=aa7a19b77b86d984
CREATE VIEW v AS SELECT i.id, k.name FROM items i LEFT JOIN kinds k ON k.id = i.kind_id
-- = Spj build=3eba1dd84b3cd5bf refresh=f114a65c7bbe05c1 chunk-units=d6d352e487753d8c units=d4921dce605959f6 keys=0fd89a94ff48e66b hop=f3012a15587e12f3
CREATE VIEW v AS SELECT i.id AS _key, v.val FROM items i JOIN item_values v ON v.item_id = i.id AND v.key_id = 99
-- = Spj build=24e71471bca79d0d refresh=7a823bad0c287c4a chunk-units=902b9242feb471ef units=9b7b55397b4b6d22
CREATE VIEW v AS SELECT i.id AS _key, v.val FROM items i JOIN item_values v ON v.item_id = i.id AND v.key_id = 99 WHERE v.item_id IN (:keys)
-- = Spj build=eefa0df44afab775 refresh=98f54b4922823fa7 chunk-units=2fb22748c02ab09d units=769db22fbfc2cb21
CREATE VIEW v AS SELECT i.id AS _key, v.val FROM items i JOIN item_values v ON v.item_id = i.id AND v.key_id = 99 WHERE i.kind_id IN (:keys)
-- = Spj build=2c3953d949f7207b refresh=6f67a967ea4d74d4 chunk-units=cec96df59c292418 units=d35aa6b661d2fa67
CREATE VIEW v AS SELECT i.id AS _key, v.val FROM items i JOIN item_values v ON v.item_id = i.id
-- = Spj build=e870387858ff7ac4 refresh=34b6330aefb570c7 chunk-units=6781c6d7dbb1abf8 units=e21b1bb9c7bf8cfe
CREATE VIEW v AS SELECT i.id AS _key, k.name FROM items i JOIN kinds k ON k.id = i.kind_id
-- = Spj build=3521d87968d28a4a refresh=dfc92ba60756ef9b chunk-units=64f532a0da842349 units=4b46b8f2d74d5125 keys=64118db5c35683cb hop=f3012a15587e12f3
-- src/accumulate.rs
CREATE TABLE r (id INT PRIMARY KEY, label VARCHAR(20), e INT, w INT)
CREATE TABLE t (id INT PRIMARY KEY, a INT, e INT, k1 INT, k2 VARCHAR(10), big BIGINT UNSIGNED, amount DECIMAL(12,4), s VARCHAR(20), price DECIMAL(10,2), total INT, note TEXT, customer_id INT, n INT)
CREATE VIEW v AS SELECT r.id, r.label, t.id AS tid FROM r LEFT JOIN t ON t.e = r.e
-- = Spj build=144c75f94aa777bc refresh=6b1ba8bf93b9a67e chunk-units=1a6113105cad13a2 units=d0ca201229ef0d76 keys=92f4ec66f722efe3 hop=1a0f006a6a6a28e4
CREATE TABLE ent (id INT PRIMARY KEY, label VARCHAR(20))
CREATE VIEW v AS SELECT id, label FROM ent
-- = Spj build=3b4701685fa6c4a8 refresh=63a011d4c2972991 chunk-units=d0dde4446589e52d units=2ade64c1714a8167
CREATE TABLE tag (name VARCHAR(20), value VARCHAR(20))
CREATE VIEW w AS SELECT name, value FROM tag
-- = Spj build=4b3d3d5827cb0608 refresh=0de674a29d6552ba chunk-units=601adc1bddc2fd77 units=1930c685191af353
CREATE TABLE attrs (e INT NOT NULL, aid INT NOT NULL, scope INT NOT NULL, v VARCHAR(20), PRIMARY KEY (e, aid, scope), FOREIGN KEY (e) REFERENCES ent (id) ON DELETE CASCADE)
CREATE TABLE link (gid INT NOT NULL, oid INT NOT NULL, eid INT NOT NULL, ver INT, pos INT, PRIMARY KEY (gid, oid))
CREATE VIEW v AS SELECT c.gid, MAX(a.v) AS v FROM link c JOIN ent e ON e.id = c.eid JOIN attrs a ON a.e = e.id AND a.aid = 7 AND a.scope IN (0, -1) GROUP BY c.gid
-- = Grouped build=44460e3d2aaf6329 refresh=8ea080a3669bc733 chunk-units=5506992d688a410c units=93aba83413908e28 lookup=2489524262b555b5 combination=f92961ee2d98c158 hop=24476e5e17b4b167 seed=bb60051c9cff9411
CREATE VIEW v AS SELECT c.gid, c.eid, a.v FROM link c JOIN attrs a ON a.e = c.eid AND a.aid = 7 WHERE a.scope = 0
-- = Spj build=f5b2323f4b320aec refresh=88f40f6e37e07177 chunk-units=7e1bae97c08128a3 units=b5fd25207626c8be keys=af890300516ddada hop=2811df8efafc19bb seed=a879f88b8f1e7750
CREATE VIEW v AS SELECT e.id, MAX(a.v) AS v FROM ent e LEFT JOIN attrs a ON a.e = e.id AND a.aid = 7 AND a.scope = 0 GROUP BY e.id
-- = Grouped build=a24949b725f10472 refresh=ec4447d4456cff01 chunk-units=daae8a95572ce274 units=d8389e5dab7a79b1
CREATE VIEW v AS SELECT e.id, MAX(a.v) AS v FROM ent e JOIN attrs a ON a.e = e.id GROUP BY e.id
-- = Grouped build=f911aacf37937a2b refresh=1b7765d9c94f90a3 chunk-units=84737f05c10c565b units=0d38f5a0299401ec
CREATE VIEW v AS SELECT c.gid, e.id, MAX(a.v) AS v FROM link c JOIN ent e ON e.id = c.eid JOIN attrs a ON a.e = e.id AND a.aid = 7 GROUP BY c.gid, e.id
-- = Grouped build=64b31cc8aa92a1f3 refresh=5bddff88bac504ae chunk-units=54d878888fb8761c partial=4eae2e80b92ae16a units=adb31f402c68d21f
CREATE TABLE leaf (seq INT NOT NULL, mid_id INT NOT NULL, qty INT, tag VARCHAR(10), PRIMARY KEY (mid_id, seq))
CREATE VIEW v AS SELECT mid_id, seq, qty FROM leaf WHERE qty >= 0
-- = Spj build=026f94a1e3a3997c refresh=2bf830cef178c721 chunk-units=2e377745191ebc49 units=7ea4477378c2f0da
CREATE VIEW v AS SELECT seq, mid_id, qty, tag FROM leaf WHERE qty >= 0
-- = Spj build=14b5f800b9959746 refresh=71f7b6395bf88b0a chunk-units=2e377745191ebc49 units=7ea4477378c2f0da
CREATE VIEW v AS SELECT id FROM items
-- = Spj build=3cf321d7b27470e4 refresh=e85213926003a776 chunk-units=3277b33a78f62469 units=b1355ed87f02b2de
CREATE TABLE grp (gid INT PRIMARY KEY, name VARCHAR(20))
CREATE TABLE notes (eid INT NOT NULL, seq INT NOT NULL, val VARCHAR(20), PRIMARY KEY (eid, seq))
CREATE TABLE subs (eid INT NOT NULL, ver INT NOT NULL, val VARCHAR(20), PRIMARY KEY (eid, ver))
CREATE VIEW v AS SELECT g.gid, COUNT(*) AS n, MAX(w.val) AS x, MAX(v.val) AS y FROM grp g JOIN link c ON c.gid = g.gid JOIN notes w ON w.eid = c.eid JOIN subs v ON v.eid = c.eid AND v.ver = c.ver GROUP BY g.gid
-- = Grouped build=21195f4990635b37 refresh=bd9cab4660d0caf3 chunk-units=fb6f170cf0c9d718 units=c7820cd499a568a8 lookup=6a47e4c137b8ddc1 combination=4f9622800bf76353 hop=645d5f66199e3b3e
CREATE VIEW v AS SELECT eid, seq, val FROM notes
-- = Spj build=d540bf1ea27012a9 refresh=2794babfb43b45a1 chunk-units=65ea74a5a4149d24 units=d2e9e0015a24aac6
CREATE VIEW v AS SELECT seq, val FROM notes
-- = Spj build=50d138cce6cf0b95 refresh=0fa53434e2029e6a chunk-units=2f521420fa33a228 units=1da7a938d3b24b1f
CREATE VIEW v AS SELECT seq, eid, val FROM notes
-- = Spj build=da80371f1b4f3c1a refresh=d70e6615222b1c9b chunk-units=65ea74a5a4149d24 units=d2e9e0015a24aac6
CREATE VIEW v AS SELECT eid AS fk, seq, val FROM notes
-- = Spj build=52231a348c989484 refresh=01242f2b088b0222 chunk-units=65ea74a5a4149d24 units=d2e9e0015a24aac6
CREATE VIEW v AS WITH t AS (SELECT eid, seq, val FROM notes) SELECT eid, seq, val FROM t
-- = Spj build=b560bdce2a8f1380 refresh=7aa61fdcc10622e8 chunk-units=e23130fffd497ee6 units=b9b68068d464bec5
CREATE VIEW v AS WITH t AS (SELECT eid, COUNT(*) AS n FROM notes GROUP BY eid) SELECT eid, n FROM t
-- = Grouped build=5ff70c04d65a0080 refresh=94fb155668c28192 chunk-units=5c3daabcde96edd1 units=5164bcda827d4073
CREATE TABLE sets_notes (set_id INT NOT NULL, note_id INT NOT NULL, PRIMARY KEY (set_id, note_id))
CREATE VIEW wc_notes_by_set AS SELECT set_id, COUNT(*) AS n FROM sets_notes GROUP BY set_id
-- = Grouped build=6bd73dce27afcfb6 refresh=366f6cee7a2b1cf1 chunk-units=a3d8c43fdc279c7c units=eeef36dfe897c6e9
CREATE VIEW v AS SELECT l.gid, l.pos, COUNT(*) AS n FROM links l GROUP BY l.gid, l.pos
-- = Grouped build=5235da3ddde4e8d7 refresh=69f792832d3bc63f chunk-units=2ab2189c824a7079 units=48e985154beac44a seed=0450ade0a11f3d1e
CREATE VIEW v AS SELECT k1, k2, COUNT(*) AS n FROM t GROUP BY k1, k2
-- = Grouped build=801aae4315a64f32 refresh=06fbf9b16c721cd4 chunk-units=299f1296206d0de8 units=3518a389a6de54b9
CREATE VIEW v AS SELECT big, COUNT(*) AS n FROM t GROUP BY big
-- = Grouped build=90e3769f6dd61b3e refresh=d7f306929b63a860 chunk-units=6d9a49901144c8ea units=f962448056bb0253
CREATE VIEW v AS SELECT amount, COUNT(*) AS n FROM t GROUP BY amount
-- = Grouped build=5c39600152d7f16b refresh=cd0c5a6dce5992f8 chunk-units=d0d34d618240b82a units=9e6f6872bd82a6af
CREATE VIEW v AS SELECT s, COUNT(*) AS n FROM t GROUP BY s
-- = Grouped build=101d0c8a49396f54 refresh=89308a207a28bbcc chunk-units=76e6428f0fe4966f units=318e1cb4209e2984
CREATE TABLE u (id INT PRIMARY KEY, name VARCHAR(20) CHARACTER SET latin1, k VARBINARY(8), note VARCHAR(20))
CREATE VIEW v AS SELECT u.name, COUNT(*) AS n FROM u JOIN t ON t.s = u.id GROUP BY u.name
-- = Grouped build=24caa3a6686e4403 refresh=338efeff7e79bdc1 chunk-units=b252967f6d18c28b units=620c0a390ae49dac lookup=9ccb88699114cce2 combination=a2de2f1ddc86656f
CREATE VIEW vl AS SELECT u.id, t.s FROM u JOIN t ON t.k1 = u.name
-- = Spj build=bc947d037580ae8b refresh=2f34a666bd060c1d chunk-units=5c49a09052511b59 units=12d86c83fe40bc9d keys=85f4ac88fd43335f
CREATE TABLE w (id INT PRIMARY KEY, v VARCHAR(20) CHARACTER SET latin1, s BINARY(4))
CREATE VIEW vw AS SELECT u.id, w.v FROM u JOIN w ON w.v = u.name
-- = Spj build=07f48b419c45c483 refresh=61fd0359294e979d chunk-units=1a624b9fc04cb683 units=32cc2b4bc2663cde keys=4aefec687de02969
CREATE VIEW v_uw AS SELECT u.id, w.v, w.s FROM u JOIN w ON w.v = u.k
-- = Spj build=918b8c48aadb6308 refresh=a7f744cf8dcd4231 chunk-units=11b0ebc90fb51a8d units=b3c54f893e20df1d keys=53e0597b05d75e94
CREATE TABLE c (id INT PRIMARY KEY, pid INT, num INT, name VARCHAR(20), b VARCHAR(20) COLLATE utf8mb4_bin, ref INT, ts TIMESTAMP, dt DATETIME, big BIGINT UNSIGNED)
CREATE VIEW vc AS SELECT pid, COUNT(*) AS n FROM c GROUP BY pid
-- = Grouped build=7538ff3e2157eef1 refresh=b19d113622543082 chunk-units=153b0dd09afa07e8 units=07d456c7df30b32d
-- src/analyze/tests.rs
CREATE TABLE s_bin (id INT PRIMARY KEY, code VARCHAR(20) COLLATE utf8mb4_bin NOT NULL UNIQUE, v INT)
CREATE VIEW v AS SELECT c.id FROM c WHERE c.name COLLATE utf8mb4_general_ci IN (SELECT b.code FROM s_bin b)
-- = Spj build=10b94c2170b5242d refresh=4d72e7f7bd3661ae chunk-units=7928ea14f126ceeb units=5a6390ced8886060 lookup=c31bf79029c0b210
CREATE VIEW v AS SELECT c.id FROM c WHERE c.name IN (SELECT b.code FROM s_bin b)
-- = Spj build=8d7a30a0bf0319f4 refresh=4dc26fecfc1525d6 chunk-units=f817978c209fa3d1 units=c2c35994bba043c6 lookup=7c9e836d73a23ab1
CREATE VIEW v AS SELECT c.id FROM c ORDER BY c.name COLLATE utf8mb4_general_ci
-- = Spj build=1c9b6eec0156f2eb refresh=76dc3cde9b3903ce chunk-units=7eb9c860b18d21eb units=af81341dd24a11e2
CREATE VIEW v AS SELECT c.id, b.code COLLATE utf8mb4_general_ci AS cd FROM c JOIN s_bin b ON b.code COLLATE utf8mb4_general_ci = c.name
-- = Spj build=2703bfdb04dd8523 refresh=8e3ca50f8208efe3 chunk-units=061d112940bf535a units=68423d9ff614f898 keys=3f6238a9c5a6ca5e
CREATE VIEW v AS SELECT c.id, c.name COLLATE utf8mb4_general_ci AS nm FROM c
-- = Spj build=0d77017e7fd1b8b6 refresh=1e955b589a98ee13 chunk-units=7eb9c860b18d21eb units=af81341dd24a11e2
CREATE VIEW v AS SELECT c.name COLLATE utf8mb4_general_ci AS nm, COUNT(*) AS n FROM c GROUP BY c.name COLLATE utf8mb4_general_ci
-- = Grouped build=893e67220355e944 refresh=44c49ef228430c83 chunk-units=e44bdcf928afd55d units=4f86945da783d9a5 lookup=910dd8757685c53f
CREATE VIEW v AS SELECT c.id FROM c GROUP BY c.id HAVING MAX(c.name COLLATE utf8mb4_general_ci) = 'x'
-- = Grouped build=4bf825101bfdac99 refresh=1f6c67b3514e98c8 chunk-units=f9a18310cc642c36 units=565bc44ec39bbf61
CREATE VIEW v AS SELECT c.id, (SELECT b.code COLLATE utf8mb4_general_ci FROM s_bin b LIMIT 1) AS x FROM c
-- = Full("subquery") full=da113bb12cc5f807
CREATE VIEW v AS WITH s AS (SELECT b.code COLLATE utf8mb4_general_ci AS cd FROM s_bin b) SELECT t.cd FROM s AS t JOIN c ON c.name = t.cd
-- = Spj build=7167a17f4c1be5b1 refresh=5c9123333e9c365c chunk-units=30d806b114197f97 units=be8594a7b52d98c7 keys=b250dc22caa9e176
CREATE TABLE skus (code VARCHAR(20) NOT NULL UNIQUE, a INT NOT NULL, b INT NOT NULL, g INT, gn INT, s VARCHAR(20), note TEXT, UNIQUE KEY (a, b))
CREATE VIEW v AS SELECT gn FROM skus
-- = Spj build=48d72d32e29470c9 refresh=def96f41c631b86c chunk-units=ea6ccc45b4125266 units=5554c93b3fd94db9
CREATE VIEW v AS SELECT code FROM skus
-- = Spj build=c1fd8bf89e932dc5 refresh=66eba89f1df175b5 chunk-units=a04eda247cd34373 units=e0f69d22a75d3a61
CREATE TABLE obj (oid INT PRIMARY KEY, id INT NOT NULL UNIQUE, name VARCHAR(20))
CREATE TABLE obj_attr (id INT NOT NULL, oid INT NOT NULL, aid INT NOT NULL, scope INT NOT NULL, val VARCHAR(20), big BIGINT, PRIMARY KEY (oid, aid, scope), FOREIGN KEY (oid) REFERENCES obj (oid) ON DELETE CASCADE)
CREATE VIEW v AS SELECT o.id, a.big AS x, b.big AS y FROM obj o JOIN obj_attr a ON a.oid = o.id AND a.aid = 7 LEFT JOIN obj_attr b ON b.oid = o.id AND b.aid IN (8) AND b.scope = 2 WHERE a.scope = 2
-- = Spj build=bad1273ef140db28 refresh=8432327c96aca90d chunk-units=df929d501fe05da7 units=cf3493087069bc40 keys=a43bde9fbb4891ed hop=105701ebac101e22 seed=c41615e7f6718fe5
CREATE VIEW v AS SELECT o.id, a.big AS x, b.big AS y FROM obj_attr a JOIN obj o ON o.id = a.oid AND 7 = a.aid AND a.scope IN (2) LEFT JOIN obj_attr b ON b.oid = o.id AND b.aid = 8 AND 2 = b.scope
-- = Spj build=18ff0bf5f6391935 refresh=3f88c0dbfd6246f6 chunk-units=8992baf2a745a21a units=90827efae2e62a69 keys=566aa2e04b10c43f hop=1a6114cc1912d48c seed=b54323898222ff35
CREATE VIEW v AS SELECT o.id, a.big AS x, b.big AS y FROM obj o, obj_attr a LEFT JOIN obj_attr b ON b.oid = a.oid AND b.scope = 2 AND b.aid = 8 WHERE a.oid = o.id AND a.scope = 2 AND a.aid = 7
-- = Spj build=171bb99e0b9bc772 refresh=c5f3b94055a7adac chunk-units=f8f7378b5da43868 units=84db17493b653b53 keys=0060935dc2d01de2 hop=a352d24806ab1eea seed=1414911258afc215
CREATE VIEW v AS SELECT o.id, a.big AS x, b.big AS y FROM obj o JOIN obj_attr a ON a.oid = o.id LEFT JOIN obj_attr b ON b.oid = o.id AND b.aid IN (8) AND b.scope = 2 WHERE a.scope = 2 AND a.aid IN (7)
-- = Spj build=fc436d9272ed9a60 refresh=c25df0947704f1f4 chunk-units=fa34734603db12a6 units=b4806b2dbca9cda6 keys=08c8a29b2674352a hop=105701ebac101e22 seed=4f75fb3ea6ae8882
CREATE VIEW v AS SELECT o.id, a.big AS x, b.big AS y FROM obj o JOIN (SELECT * FROM obj_attr WHERE aid = 7 AND scope = 2) a ON a.oid = o.id LEFT JOIN (SELECT * FROM obj_attr WHERE scope = 2 AND aid = 8) b ON b.oid = o.id
-- = Spj build=2e0b9929ef934eb5 refresh=13e92a862f8ca1cd chunk-units=10ca92528f40f885 units=9d7032a7db0cd253 keys=e81f6027147bff61 hop=105701ebac101e22 seed=f3515574eaacbe8b
CREATE VIEW v AS SELECT o.id FROM obj o JOIN obj_attr a ON a.oid = o.id JOIN obj_attr b ON b.oid = o.id AND b.aid = a.aid LEFT JOIN obj_attr c ON c.oid = o.id AND c.scope = a.scope WHERE a.aid = 7 AND a.scope = 2
-- = Spj build=37c918be1636b3db refresh=1009a687d108beae chunk-units=9d4fe0d4664bf6ba units=99ecb67670ca4e1c keys=7b6bbb25ad697ef2 hop=0e9bbe5c0fc498a5 seed=f502839ca831350e
CREATE VIEW v AS SELECT o.id FROM obj o JOIN obj_attr a ON a.oid = o.id AND o.id = 5
-- = Spj build=c6a58a41ba04d28f refresh=b6a407b4a8ff6c8a chunk-units=9e67207b9dccc128 units=be80a2fff9d4b90f keys=72d9b74ad40a0c48 presence=e93a14d673438b94 hop=2bd6a9e6b663f0c5
CREATE VIEW v AS SELECT o.id, a.scope FROM obj o LEFT JOIN obj_attr a ON a.oid = o.id AND o.id = 5
-- = Spj build=979e6a2792426847 refresh=cd6694557e540c1d chunk-units=ea5cc7abbcb70b2c units=c0864b19ea22cf5d keys=9be76b0029b99020 hop=e9fb1c3a18929e10 seed=be6cde542db904fa
CREATE TABLE grp_attr (gid INT NOT NULL, aid INT NOT NULL, val VARCHAR(20), PRIMARY KEY (gid, aid))
CREATE VIEW v AS SELECT c.gid, o.oid, MAX(a.val) AS s, MAX(ga.val) AS t, MAX(x.val) AS x FROM link c JOIN obj o ON o.oid = c.oid JOIN obj_attr a ON a.oid = o.oid AND a.aid = 7 LEFT JOIN grp_attr ga ON ga.gid = c.gid AND ga.aid = 4 LEFT JOIN obj_attr x ON x.val = a.val GROUP BY c.gid, o.oid
-- = Grouped build=549bd8526d1a6840 refresh=c5bf9c393f600748 chunk-units=856595096f278bbd partial=68f0fd527318e8d7 units=51ac2a59f397708c lookup=240c6872c3bc0f3c hop=34867a9cc469c68a seed=f9a56bb5ba9cebe0
CREATE VIEW v AS SELECT c.gid, o.oid, MAX(a.val) AS s FROM link c JOIN obj o ON o.oid = c.oid JOIN obj_attr a ON a.oid = o.oid AND a.aid = 7 GROUP BY c.gid, o.oid
-- = Grouped build=567b54badde8805c refresh=57164c69d5daf3e0 chunk-units=e6bff30009b0db61 partial=725eeb6594db3937 units=ed75f4f3cfaaf563
CREATE VIEW v AS SELECT c.gid, o.oid, MAX(a.val) AS s FROM obj_attr a JOIN obj o ON o.oid = a.oid JOIN link c ON c.oid = o.oid WHERE a.aid = 7 GROUP BY c.gid, o.oid
-- = Grouped build=b5dc6ab2cc250a7b refresh=ccb1322615f0a7be chunk-units=70064c257631eff9 partial=d42ed0767c39be64 units=e605dd08be512ffa
CREATE VIEW v AS SELECT c.gid, o.oid, MAX(a.val) AS s FROM link c JOIN obj o JOIN obj_attr a ON a.aid = 7 WHERE o.oid = c.oid AND a.oid = o.oid GROUP BY c.gid, o.oid
-- = Grouped build=b81f5837fb665928 refresh=60e19db7a80766c4 chunk-units=d7a75870dcc313b7 partial=242b75882d4d56f1 units=0c1a3becf87acaa7
CREATE VIEW v AS SELECT c.gid, o.oid, MAX(a.val) AS s FROM link c, obj o, obj_attr a WHERE o.oid = c.oid AND a.oid = c.oid AND a.aid = 7 GROUP BY c.gid, o.oid
-- = Grouped build=aac0fba6943c73c7 refresh=56099a122829cc19 chunk-units=6c65ac2a38d75493 partial=017b9f2cec6bd0d1 units=093e7f64c6b77640
CREATE VIEW v AS WITH w AS (SELECT c.gid AS g, o.oid AS ob, a.val AS v FROM link c JOIN obj o ON o.oid = c.oid JOIN obj_attr a ON a.oid = o.oid AND a.aid = 7) SELECT g AS grp, ob AS object, MAX(v) AS s FROM w GROUP BY g, ob
-- = Grouped build=86346368a193ffa1 refresh=f5ad34d5e23c92d4 chunk-units=919e2472eacccc3f partial=a63f6bd54bf37aa3 units=8636712bdf801637
CREATE VIEW v AS SELECT d.g, d.ob, MAX(d.v) AS s FROM (SELECT c.gid AS g, o.oid AS ob, a.val AS v FROM link c JOIN obj o ON o.oid = c.oid JOIN obj_attr a ON a.oid = o.oid WHERE a.aid = 7) d GROUP BY d.g, d.ob
-- = Grouped build=d7b18c17b9317239 refresh=64d2bba18b00b05c chunk-units=12c2a4f03c2e1c7e partial=38abc9804de60148 units=9a1bd16ecdd8823e
CREATE VIEW v AS SELECT o.oid AS object, MAX(a.val) AS s FROM link c JOIN obj o ON o.oid = c.oid JOIN obj_attr a ON a.oid = o.oid AND a.aid = 7 GROUP BY c.gid, o.oid
-- = Grouped build=149778a2a2641fe6 refresh=c1658c7ed8e82bcf chunk-units=5f38265573979875 partial=a06508af90ce8422 units=136b742c41c403fb
CREATE VIEW v AS SELECT c.gid + 0 AS g, o.oid, MAX(a.val) AS s, MAX(ga.val) AS t FROM link c JOIN obj o ON o.oid = c.oid JOIN obj_attr a ON a.oid = o.oid AND a.aid = 7 LEFT JOIN grp_attr ga ON ga.gid = c.gid GROUP BY c.gid + 0, o.oid
-- = Grouped build=e019b6bccc94aed7 refresh=81cd527b8c29aca0 chunk-units=f8d910e438dea687 partial=c2cdf125adf70363 units=7065f6f716190885 lookup=2bca44a2dcd57ef7 hop=e9e71a53d4e44e2b
CREATE VIEW v AS SELECT a.oid, a.aid, COUNT(*) AS n FROM obj_attr a JOIN obj_attr b ON b.oid = a.oid AND b.aid = a.aid GROUP BY a.oid, a.aid
-- = Grouped build=1a91eafc6ce66a6d refresh=575200af7a6e2e60 chunk-units=f051a67983868621 units=97beff16dcd84b08 seed=4c1043ec8f2f03d4
CREATE VIEW v AS SELECT c.gid, c.oid, a.val FROM link c JOIN obj_attr a ON a.oid = c.oid AND a.aid = 7
-- = Spj build=516e7d3275d53d55 refresh=53544c1f135adb8f chunk-units=97c77315029ea09e units=44280d3d006fbf4d keys=55a63892be899e95 hop=3a5532335dab54f9 seed=c759b41eb1202221
CREATE VIEW v AS SELECT o.oid, MAX(a.val) AS v FROM obj o JOIN obj_attr a ON a.val = o.oid + 1 GROUP BY o.oid
-- = Grouped build=fea3ca5987c1005d refresh=20274cd8b2922aa5 chunk-units=a06678c6260cd7b5 units=4ad1ff644492cec2 lookup=97c0bd8ed5f27671 seed=f9a56bb5ba9cebe0
CREATE VIEW v AS SELECT c.gid, o.oid, MAX(a.val) AS x, MAX(b.val) AS y FROM link c JOIN obj o ON o.oid = c.oid JOIN obj_attr a ON a.oid = o.oid AND a.aid = 7 LEFT JOIN obj_attr b ON b.oid = o.oid AND b.aid IN (8, 9) GROUP BY c.gid, o.oid
-- = Grouped build=db046506cd38a27f refresh=098e7f22e26cc797 chunk-units=2fccb2f70ff670a4 partial=3f9c55104ac89246 units=4c84d9f06f5aae1f
CREATE VIEW v AS SELECT c.gid, c.oid, MAX(a.val) AS x FROM link c JOIN obj_attr a ON a.oid = c.oid AND a.aid = 7 GROUP BY c.gid, c.oid
-- = Grouped build=c9ffd1c6e56952f8 refresh=17b893c361b7dbe2 chunk-units=17b83726097b33b3 partial=b978c30e653b129d units=cd3843fa37df8503
CREATE VIEW v AS SELECT c.gid, c.oid, MAX(a.val) AS x FROM link c JOIN obj_attr a ON a.val = c.pos GROUP BY c.gid, c.oid
-- = Grouped build=bd60b8baa3dc85f8 refresh=9afd2219172011d4 chunk-units=576c201168aebc9d units=071029f95ef612db lookup=b31fb005de299ce4 seed=f9a56bb5ba9cebe0
CREATE VIEW v AS SELECT c.gid, o.oid, MAX(b.val) AS y FROM link c JOIN obj o ON o.oid = c.oid LEFT JOIN obj_attr b ON b.oid = o.oid AND b.aid = 8 GROUP BY c.gid, o.oid HAVING MAX(b.val) IS NULL
-- = Grouped build=3f82225488195a75 refresh=6ca64702f49a93fd chunk-units=7e7d7024881cc2f8 partial=a8d286c277e8006c units=61d9f4ca42b2a769
CREATE VIEW v AS SELECT c.gid, c.oid, MAX(a.val) AS x, MAX(b.val) AS y FROM link c JOIN obj_attr a ON a.oid = c.oid AND a.aid = 7 LEFT JOIN obj_attr b ON b.oid = c.oid GROUP BY c.gid, c.oid
-- = Grouped build=ca36b03e9d991fea refresh=1a77a4cf6f389c5a chunk-units=0a98d32610053893 partial=f7839c0df00c83e2 units=31cbaabed21f4d5d
CREATE TABLE kind (kid INT NOT NULL, rid INT NOT NULL, PRIMARY KEY (kid, rid))
CREATE VIEW v AS SELECT a.id, a.val, k.kid FROM obj_attr a JOIN kind k ON k.kid = a.val AND k.rid = 3
-- = Spj build=13213ac248788de8 refresh=3f2f613f8956bc35 chunk-units=245e2e14741a786f units=5abfabeae6da90d5 keys=9361f4e67a48ad62 seed=f9a56bb5ba9cebe0
CREATE VIEW v AS SELECT a.id, a.val, k.kid FROM obj_attr a JOIN kind k ON k.kid = a.aid AND k.rid = 3
-- = Spj build=50e2d8783b96ba76 refresh=743afa44ba1bd2fd chunk-units=4d1821c253bfa564 units=cabc941cb18a3e6f keys=70550cf2801a6acb hop=66942565489df597 seed=be6cde542db904fa
CREATE VIEW v AS SELECT a.id, a.val FROM obj_attr a WHERE a.aid = 7
-- = Spj build=803cd315cc6ee0a9 refresh=31f99f02688d76c0 chunk-units=335e606c8344c1ce units=0833db7cc8f51be8 seed=c759b41eb1202221
CREATE VIEW v AS SELECT c.gid, c.oid, MAX(b.val) AS y FROM link c LEFT JOIN obj_attr b ON b.oid = c.oid AND b.aid = 8 GROUP BY c.gid, c.oid HAVING MAX(b.val) IS NULL
-- = Grouped build=03ce66865f66c1ea refresh=164d17d55c9cd2e2 chunk-units=25399f8220a6d4a3 partial=de3297fd0a7f672c units=72994da4379a12e6
CREATE VIEW v AS SELECT c.gid, c.oid, MAX(b.val) AS y FROM link c LEFT JOIN obj_attr b ON 8 = b.aid AND c.oid = b.oid GROUP BY c.gid, c.oid HAVING MAX(b.val) IS NULL
-- = Grouped build=481b10b1592478a5 refresh=b41a6d8e4240e104 chunk-units=f097613489bdfa70 partial=fb33f330ff8b0c9e units=038fb248eba93d4d
CREATE VIEW v AS SELECT c.gid, c.oid, MAX(b.val) AS y FROM link c LEFT JOIN obj_attr b ON b.oid = c.oid AND b.aid IN (8) GROUP BY c.gid, c.oid HAVING MAX(b.val) IS NULL
-- = Grouped build=da08408ed744a186 refresh=144b63b9569ae693 chunk-units=b36ba646adfc17aa partial=4c81414ede13fe67 units=a413c4301a2b147a
CREATE VIEW v AS SELECT c.gid, c.oid, MAX(b.val) AS y FROM link c LEFT JOIN obj_attr b ON c.oid IN (b.oid) AND b.aid = 8 GROUP BY c.gid, c.oid HAVING MAX(b.val) IS NULL
-- = Grouped build=febb3794c31eba37 refresh=663127b690e42143 chunk-units=1dab122b00eb9acd partial=9bdb9866a5ebf0c8 units=1efb164d3b673cab
CREATE VIEW v AS SELECT MAX(b.val) AS y FROM link c LEFT JOIN obj_attr b ON b.oid = c.oid AND b.aid = 8 GROUP BY c.gid, c.oid HAVING MAX(b.val) IS NULL
-- = Grouped build=e098251b38a0b200 refresh=2e232db358ef40e9 chunk-units=5c7eae418572711b partial=5bf0df2960800191 units=b560b18f4f399697
CREATE VIEW v AS SELECT d.g, d.ob, MAX(d.v) AS y FROM (SELECT c.gid AS g, c.oid AS ob, b.val AS v FROM link c LEFT JOIN obj_attr b ON b.oid = c.oid AND b.aid = 8) d GROUP BY d.g, d.ob HAVING MAX(d.v) IS NULL
-- = Grouped build=1d47fc76984d9c21 refresh=74bcf66560e7850e chunk-units=63caf9078ee0f1c8 partial=02a94ad303965910 units=ed61ec2d0bdd94ec
CREATE VIEW v AS SELECT c.gid, c.oid, MAX(a.val) AS x FROM obj_attr a JOIN link c ON c.oid = a.oid WHERE a.aid = 7 GROUP BY c.gid, c.oid
-- = Grouped build=7141d1b3c63f9f0d refresh=b0f922d2d02d1408 chunk-units=67f6c5651ca7b064 partial=cfba4d96d389ff91 units=6db3ef985509efbe
CREATE VIEW v AS SELECT c.gid, c.oid, MAX(a.val) AS x FROM link c, obj_attr a WHERE a.oid = c.oid AND a.aid IN (7) GROUP BY c.gid, c.oid
-- = Grouped build=865f31ecc87507aa refresh=5e027920eb22ed2b chunk-units=d56d25fb487fd005 partial=cb634ec3bb52309f units=9c41e9f4fb00a431
CREATE VIEW v AS SELECT c.gid, c.oid, MAX(a.val) AS x FROM link c JOIN obj_attr a ON 7 = a.aid AND c.oid = a.oid GROUP BY c.gid, c.oid
-- = Grouped build=2e1353f85c569bb2 refresh=665c29568e024e71 chunk-units=0a2ed8dcd3f665f2 partial=3ed92ecf5709ae89 units=017009cd9d725ae2
CREATE VIEW v AS WITH w AS (SELECT c.gid AS g, c.oid AS ob, a.val AS v FROM link c JOIN obj_attr a ON a.oid = c.oid AND a.aid = 7) SELECT g AS grp, ob AS object, MAX(v) AS x FROM w GROUP BY g, ob
-- = Grouped build=50dd864a54030248 refresh=ba498425c3208be4 chunk-units=e17f689190835e31 partial=4b8d7acbc62c6da3 units=a820ae4d0554fbec
CREATE VIEW v AS SELECT d.g, d.ob, MAX(d.v) AS x FROM (SELECT c.gid AS g, c.oid AS ob, a.val AS v FROM link c JOIN obj_attr a ON a.oid = c.oid WHERE a.aid = 7) d GROUP BY d.g, d.ob
-- = Grouped build=64fbecee1fafff2e refresh=94c63d685284f754 chunk-units=7047762f3f29693c partial=e0254837393c2164 units=81c48539e05e6647
CREATE VIEW v AS SELECT MAX(a.val) AS x FROM link c JOIN obj_attr a ON a.oid = c.oid AND a.aid = 7 GROUP BY c.gid, c.oid
-- = Grouped build=32bd5a85e2c20448 refresh=a23c68e59ba85a61 chunk-units=56239aea4d93ae31 partial=75de04e05ef248dc units=395715035d7e5209
CREATE TABLE ch (a INT NOT NULL, b INT NOT NULL, seq INT NOT NULL, val VARCHAR(20), PRIMARY KEY (a, b, seq), FOREIGN KEY (a, b) REFERENCES pair (a, b) ON DELETE CASCADE)
CREATE TABLE pair (a INT NOT NULL, b INT NOT NULL, v INT, PRIMARY KEY (a, b))
CREATE VIEW v AS SELECT a, b, seq, val FROM ch
-- = Spj build=e05072b8cae9b912 refresh=8c78d9d764888c64 chunk-units=4a876859bbb9efb1 units=8cf92c70f5d2d6d4 seed=1f32adc53de93ccd
CREATE VIEW v (ca, cb, cs, cv) AS SELECT a, b, seq, val FROM ch
-- = Spj build=e05072b8cae9b912 refresh=8c78d9d764888c64 chunk-units=4a876859bbb9efb1 units=8cf92c70f5d2d6d4 seed=1f32adc53de93ccd
CREATE VIEW v AS SELECT * FROM ch
-- = Spj build=a6cb411e0956ddff refresh=9ee922080a2e521c chunk-units=616a0672acca431a units=62e0420b7e77e63f seed=1f32adc53de93ccd
CREATE VIEW v AS SELECT a, seq, val, b + 0 AS b2 FROM ch
-- = Spj build=3f28d4f959567d63 refresh=ba8ee787317c0bcb chunk-units=89d1a614a3f13cc6 units=872b50c2fbc0a292 seed=1f32adc53de93ccd
CREATE VIEW v AS SELECT c.a, c.b, c.seq, c.val FROM ch c JOIN pair p ON p.a = c.a AND p.b = c.b
-- = Spj build=ae7a9f18aeb7b7e2 refresh=9fbf82d551372bf1 chunk-units=708f38e357c4c0db units=4289f1f36f71fcd5 keys=56a8bc22cfba5ba6 hop=179db8c1b3f00f51
CREATE VIEW v AS SELECT g.gid, COUNT(*) AS n, MAX(a.val) AS x FROM grp g JOIN link c ON c.gid = g.gid JOIN obj_attr a ON a.oid = c.oid AND a.aid = 7 GROUP BY g.gid
-- = Grouped build=e5a979ab1f829979 refresh=ea0fb9d2a0a6e869 chunk-units=489cf563d590da0f units=874ee8da39569648 lookup=2c6ac5734f464364 hop=edcb84c28c56ae25 seed=c759b41eb1202221
CREATE VIEW v AS SELECT g.gid, COUNT(*) AS n, MAX(a.val) AS x FROM obj_attr a JOIN link c ON c.oid = a.oid JOIN grp g ON g.gid = c.gid WHERE a.aid = 7 GROUP BY g.gid
-- = Grouped build=c4c92157559c652b refresh=bc4ecc5b092c2211 chunk-units=ce331fa139c41662 units=d614cc44676d69a1 lookup=8ccf0f5097ee211c hop=2a840cc2d92e024c seed=c759b41eb1202221
CREATE VIEW v AS SELECT g.gid, COUNT(*) AS n, MAX(a.val) AS x FROM grp g, link c, obj_attr a WHERE c.gid = g.gid AND a.oid = c.oid AND a.aid IN (7) GROUP BY g.gid
-- = Grouped build=d8799da8c9558ed5 refresh=4befced0782fa1bd chunk-units=bfe70fd0f49d7b51 units=2cf0aec6b67024d1 lookup=8f195b015f253169 hop=edcb84c28c56ae25 seed=c759b41eb1202221
CREATE VIEW v AS WITH w AS (SELECT g.gid AS k, a.val AS v FROM grp g JOIN link c ON c.gid = g.gid JOIN obj_attr a ON a.oid = c.oid AND 7 = a.aid) SELECT k AS grp_id, COUNT(*) AS n, MAX(v) AS x FROM w GROUP BY k
-- = Grouped build=602996c3cee1a079 refresh=ed2459c738126443 chunk-units=2aaa37337d053cff units=efc2f23ab22313f0 lookup=8aa64bd7028fcbc7 hop=abad5c5bd76f5823 seed=c759b41eb1202221
CREATE TABLE note (oid INT PRIMARY KEY, w INT)
CREATE VIEW v AS SELECT g.gid, COUNT(*) AS n, MAX(t.w) AS x FROM grp g JOIN link c ON c.gid = g.gid LEFT JOIN note t ON t.oid = c.oid GROUP BY g.gid
-- = Grouped build=475a223a50228cd0 refresh=1768aed336b6f6a7 chunk-units=60a81dc3e45a6bdf units=8bc7c9e9ea494440 lookup=e94ad31df67a7d91 hop=edcb84c28c56ae25
CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, status VARCHAR(20), total DECIMAL(10,2), note TEXT)
CREATE OR REPLACE ALGORITHM=MERGE DEFINER=`root`@`%` SQL SECURITY INVOKER VIEW `db`.`v1` (a, b) AS SELECT id, status FROM orders WITH CASCADED CHECK OPTION;
-- = Spj build=24d71ab49807a331 refresh=3eb40d6c0952d045 chunk-units=903bb4fe2aa98ddc units=7ad9676d729b58a0
CREATE VIEW v AS SELECT id, status FROM orders
-- = Spj build=24d71ab49807a331 refresh=3eb40d6c0952d045 chunk-units=903bb4fe2aa98ddc units=7ad9676d729b58a0
CREATE VIEW v AS SELECT num, COUNT(*) AS n FROM c GROUP BY num
-- = Grouped build=1eb5f14e4871980e refresh=b4b4bde35b830234 chunk-units=7d826f7f647f954d units=c1b4191d2d2b9150
CREATE TABLE t (a int)
CREATE VIEW v AS WITH t AS (SELECT 1 AS a) SELECT a FROM t
-- = Full("no FROM clause in CTE `t`") full=24a6d3c4fb1e5eaf
CREATE VIEW v AS SELECT DISTINCT status FROM orders
-- = Grouped build=91636aef48cb6981 refresh=3d2a1cd9b3e0afcc chunk-units=e5e48541e973f46d units=c0b06f62540c5970
CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50), region_id INT, FOREIGN KEY (region_id) REFERENCES regions (id) ON DELETE SET NULL)
CREATE VIEW v AS SELECT c.name FROM customers c JOIN regions USING (id) WHERE c.id IN (SELECT customer_id FROM orders WHERE total > 5) ORDER BY region_id LIMIT 3
-- = Global build=2edc28d3c0f6b1c1
CREATE VIEW v AS SELECT DISTINCT * FROM orders
-- = Grouped build=4817425b8fa8007b refresh=f9233e6eb420774e chunk-units=73b1160f1ffff83d units=b8b96c3000753d6f
CREATE VIEW v AS SELECT DISTINCT o.* FROM orders o
-- = Grouped build=471f6bcc9c9de727 refresh=e645f85c58ed6377 chunk-units=e03028edde669adf units=a1e788eea926e304
CREATE TABLE order_items (order_id INT NOT NULL, line INT NOT NULL, qty INT, price DECIMAL(10,2), PRIMARY KEY (order_id, line), FOREIGN KEY (order_id) REFERENCES orders (id) ON DELETE CASCADE)
CREATE VIEW v AS SELECT DISTINCT id FROM orders NATURAL JOIN order_items
-- = Full("table `order_items` contributes to every row (no join condition)") full=eea55cfa2f7fc470
CREATE VIEW v AS SELECT id FROM orders UNION SELECT * FROM (SELECT id FROM regions) x
-- = Full("set operation (UNION/INTERSECT/EXCEPT)") full=42fcfecba35db1ef
CREATE VIEW v AS SELECT o.id, c.name, r.name AS region FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id
-- = Spj build=2f9b98994a8d7d40 refresh=a2593bcf9d18718b chunk-units=9c1c70e0f5d72b20 units=dcb0b3889ed87843 keys=06ec61dce44e72c3 hop=3fb7745880fdcd77
CREATE VIEW v AS SELECT DISTINCT `o`.`id` FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id WHERE `c`.`id` IN (1, 2)
-- = Grouped build=3b1e0e3f6b4f7a01 refresh=cfe87080243bc53d chunk-units=0cb284e4358a7a8e units=a855d314176f1e74 lookup=6511e46116d27043 combination=20d8a0b87ca13def hop=c2f8493e90bbc908 seed=80801e2af5493e3d
CREATE VIEW v AS SELECT o.id, i.qty FROM orders o JOIN order_items i ON i.order_id = o.customer_id
-- = Spj build=f1f44d60a86a8126 refresh=ea6317ef7bdf951e chunk-units=bdc6be6100e4c22b units=745f4f9af90ad77c keys=322c41d3cc30b57b hop=50b16e32ae35cfbb seed=193aa1aa88bf12ab
CREATE TABLE logs (msg VARCHAR(50))
CREATE VIEW v AS SELECT o.id, l.msg FROM orders o JOIN logs l ON l.msg = o.status
-- = Spj build=5b999914dd071a49 refresh=77892740cbc1331a chunk-units=1df5db3cf71c0841 units=8a72423a4475686b keys=219b6c02741b5e76 hop=08ef98e47315042d
CREATE VIEW v AS SELECT o.id, i.qty FROM orders o JOIN order_items i ON i.order_id = o.id
-- = Spj build=4e32c289a8407ee1 refresh=4d44c72cd945268b chunk-units=0a24ad61fdecff15 units=f4766acd1b315519
CREATE VIEW v AS SELECT c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id GROUP BY c.name
-- = Grouped build=57fed925606c1f3c refresh=d087c85c25e3df1e chunk-units=8dbb326e613b57d1 units=f689b1eccee047b0 lookup=87216393d64a453b hop=61b44810cd1705b2 seed=6543314fe8388aec
CREATE VIEW v AS SELECT COUNT(*) AS n FROM orders
-- = Global build=13276e9dd6b3d0d7
CREATE VIEW v AS SELECT msg FROM logs
-- = Spj build=aa54e2387b9c1bfe refresh=fe63c15183174fed chunk-units=dbf38ae6129a0875 units=1c9e69f18363628c
CREATE TABLE grps (id INT PRIMARY KEY, name VARCHAR(20))
CREATE TABLE kids (id INT PRIMARY KEY, par_id INT, seq INT, qty INT, FOREIGN KEY (par_id) REFERENCES pars (id) ON DELETE CASCADE)
CREATE TABLE pars (id INT PRIMARY KEY, grp_id INT, name VARCHAR(20), label VARCHAR(20), active INT, FOREIGN KEY (grp_id) REFERENCES grps (id) ON DELETE SET NULL)
CREATE VIEW v AS SELECT k.par_id, k.seq, p.label, g.name FROM kids k JOIN pars p ON p.id = k.par_id LEFT JOIN grps g ON g.id = p.grp_id
-- = Spj build=3b3e1641f791bfd3 refresh=f9f0e71e4e50f2da chunk-units=da903bc327138668 units=6566e1768e66993d keys=4b717de5f36f8f8f hop=c24c30450d6371e0
CREATE VIEW v AS SELECT par_id, seq, qty FROM kids
-- = Spj build=65c103f23ca2cd6f refresh=f7e0d3828547bb7b chunk-units=5bd8ace901d2accf units=1334c26a0cfb0c9d seed=a8f586fc0b9a1a74
CREATE VIEW v AS SELECT k.par_id, k.seq, p.label FROM kids k JOIN pars p ON p.grp_id = k.qty
-- = Spj build=06942806a6a759da refresh=1f8629a8e15c7501 chunk-units=f8105ffeefefb2f0 units=9ab8212e2f70ca05 keys=a8aa99ed582ba2f9 hop=95ce95c55eafa014 seed=55b3c882a9790381
CREATE VIEW v AS SELECT k.id, k.qty, p.name FROM kids k LEFT JOIN pars p ON p.id = k.par_id
-- = Spj build=f1f317d36707152a refresh=6d0949aa30d48192 chunk-units=382665c13dbb4d11 units=7801761c0709d758 keys=ddb86a990457d22e hop=97526520ca51edd9 seed=9f363288f4760ff4
CREATE VIEW v AS SELECT k.id, k.qty, p.name FROM kids k LEFT JOIN pars p ON k.par_id = p.id WHERE k.qty > 1
-- = Spj build=c978ccf75d301614 refresh=0c080b9a33a177bb chunk-units=6fea464620ada6e3 units=fc4b34afa92c682f keys=39987f379aa56710 hop=97526520ca51edd9 seed=9f363288f4760ff4
CREATE VIEW v AS SELECT k.id, k.qty, p.name FROM kids k LEFT JOIN pars p ON (p.id = k.par_id)
-- = Spj build=93a4fe9d7a801a98 refresh=740a35ca2a8ca222 chunk-units=dde8c5c16a8040b1 units=166c853362ccbf4c keys=6f29bca78b4ccbc6 hop=97526520ca51edd9 seed=9f363288f4760ff4
CREATE VIEW v AS SELECT k.id, k.qty, p.name FROM kids k LEFT JOIN pars p ON p.id = k.par_id AND p.active = 1
-- = Spj build=0e574a901351c4ac refresh=e139451c19008caf chunk-units=74ec5fa2dd4fe9ca units=01f3accf543b5c09 keys=f07f1884e724fba5 hop=97526520ca51edd9 seed=4ab2e5edfeae48b9
CREATE VIEW v AS SELECT k.id, k.qty, p.name FROM kids k LEFT JOIN pars p ON p.id = k.par_id AND k.qty > 1
-- = Spj build=5c40f1f4aa2ee9f7 refresh=fb7c48688bb2c22f chunk-units=13e3117bdd58755d units=eef5d2b04110927a keys=5704f88c26db2f55 hop=97526520ca51edd9 seed=55b3c882a9790381
CREATE VIEW v AS SELECT k.id, k.qty, p.name FROM kids k LEFT JOIN pars p ON p.id = k.par_id AND p.id > 1
-- = Spj build=6ed5ac2fa005a83f refresh=b20159755d65070f chunk-units=da906d1f012b5895 units=696022f28719e23d keys=7b06447c81684b01 hop=97526520ca51edd9 seed=bcd1cbb37efcfa76
CREATE TABLE ords (id INT PRIMARY KEY, kid_id INT)
CREATE VIEW v AS SELECT o.id, k.qty, p.name FROM ords o LEFT JOIN kids k ON k.id = o.kid_id LEFT JOIN pars p ON p.id = k.par_id AND p.active = 1
-- = Spj build=04ecf9a92263f960 refresh=7be365d2c766043c chunk-units=b0fad85478935cca units=59ff04100f32a8cd keys=26c4a8de0f7cbe8f hop=26dad2554ddaeb13 seed=4ab2e5edfeae48b9
CREATE VIEW v AS SELECT o.id, k.qty, p.name FROM ords o LEFT JOIN kids k ON k.id = o.kid_id LEFT JOIN pars p ON p.id = k.par_id
-- = Spj build=e4753f40527bbfb2 refresh=6e03384597b37b04 chunk-units=569ea9bc25f888dc units=1c7101089ebfae88 keys=dfee267d9a550ced hop=26dad2554ddaeb13 seed=9f363288f4760ff4
CREATE VIEW v AS SELECT k.id, k.qty, p.name FROM kids k JOIN pars p ON p.id = k.par_id AND p.active = 1
-- = Spj build=9710cb364a974c4d refresh=112fa4031524201a chunk-units=8ea7455458088150 units=005c4a22ad69593e keys=ea5a26ed28f0cfde hop=97526520ca51edd9 seed=6770e980967a73d8
CREATE VIEW v AS SELECT k.id, k.qty, p.name FROM kids k, pars p WHERE p.id = k.par_id AND p.active = 1
-- = Spj build=45e3905489ed5953 refresh=61a6b726c1f9ad71 chunk-units=505b2b84c1f4ab3e units=4ab984b3c5a51eeb keys=c03afa9d51cad170 hop=97526520ca51edd9 seed=6770e980967a73d8
CREATE VIEW v AS SELECT p.id, p.name, k.qty FROM pars p LEFT JOIN kids k ON k.par_id = p.id AND k.qty > 2
-- = Spj build=3ee57ef8cd31b488 refresh=8a3259da9d0aa594 chunk-units=402e3a7ea3e7aa5b units=6a694f5cdc218d9b seed=9f363288f4760ff4
CREATE VIEW v AS SELECT k.id, k.qty, p.name FROM kids k JOIN ords o ON o.kid_id = k.id LEFT JOIN pars p ON p.id = o.id
-- = Spj build=c609770908560eb9 refresh=ece76e0cd26b4cc6 chunk-units=5bf86907757b9d2c units=d68072aaddf117d5 keys=8f9be8c3bcbda697 hop=fdcc7f08b86e7d83 seed=bcd1cbb37efcfa76
CREATE VIEW v AS SELECT k.id, p.name, q.name AS other FROM kids k LEFT JOIN pars p ON p.id = k.par_id LEFT JOIN pars q ON q.id = k.qty
-- = Spj build=6ad78cd2ac6f304f refresh=31b36de801258491 chunk-units=c4333b32e5fb0a20 units=24f6035b11345917 keys=ee774964e649a54d hop=6cabe7c8425b7806 seed=9f363288f4760ff4
CREATE VIEW v AS SELECT k.id, p.name, g.name AS grp FROM kids k JOIN pars p ON p.id = k.par_id LEFT JOIN grps g ON g.id = p.grp_id
-- = Spj build=11eb545686e53b08 refresh=611f980a760555af chunk-units=da903bc327138668 units=6566e1768e66993d keys=4b717de5f36f8f8f hop=c24c30450d6371e0
CREATE VIEW v AS SELECT k.id, p.name, g.name AS grp FROM kids k LEFT JOIN pars p ON p.id = k.par_id AND p.active = 1 LEFT JOIN grps g ON g.id = p.grp_id
-- = Spj build=fe2f60dc8f47fbae refresh=2eb88726591af2f5 chunk-units=a78743e09d3286e9 units=dd6a991695c32423 keys=7ee10b4f6a1b30a8 hop=97526520ca51edd9 seed=4ab2e5edfeae48b9
CREATE VIEW v AS SELECT p.id, p.name, g.name AS grp FROM pars p LEFT JOIN grps g ON g.id = p.grp_id AND g.name <> ''
-- = Spj build=1ae2904538506622 refresh=113c71fee013e39d chunk-units=2463aa35e1a2c63b units=6678b2ecc60e8ad7 keys=6a5cfd8fa18338d0 hop=8b884724dd041f2b seed=9f363288f4760ff4
CREATE TABLE nodes (id INT PRIMARY KEY, parent_id INT, name VARCHAR(20), FOREIGN KEY (parent_id) REFERENCES nodes (id) ON DELETE CASCADE)
CREATE VIEW v AS SELECT c.id, c.name, p.name AS parent FROM nodes c JOIN nodes p ON p.id = c.parent_id
-- = Spj build=c7eeec6d5d4b9931 refresh=ab3d0a2f10fbfe4f chunk-units=4fa15815ad9a27c8 units=57d2438eb1e3664d keys=c95b4da10e0285bd hop=90dab51316f5edc4 seed=38785d423a30013e
CREATE TABLE gkids (id INT PRIMARY KEY, kid_id INT, v INT, FOREIGN KEY (kid_id) REFERENCES kids (id) ON DELETE CASCADE)
CREATE VIEW v AS SELECT k.par_id, COUNT(*) AS n FROM kids k JOIN gkids g ON g.kid_id = k.id AND g.v > 0 GROUP BY k.par_id
-- = Grouped build=0a655cedcc9a41b8 refresh=640a336b5fcf7f8e chunk-units=2ce25d31c690edf4 units=a46c1fb0c900287f lookup=475558978b2fdeae hop=23ba4d437ed461cf seed=9f363288f4760ff4
CREATE VIEW v AS SELECT k.par_id, COUNT(*) AS n FROM kids k JOIN gkids g ON g.v = k.qty GROUP BY k.par_id
-- = Grouped build=08cc8156ddb94c48 refresh=33ef217454b6628d chunk-units=660c367c801743ac units=4ea19fc0779d5092 lookup=dfabc9b27ffdd8b8 hop=020cdffc18662955 seed=2331ca650fead33f
CREATE VIEW v AS SELECT n.parent_id, COUNT(*) AS n FROM nodes n GROUP BY n.parent_id
-- = Grouped build=5fb7eb869c9a546d refresh=de01a5a08e7b54f7 chunk-units=5f6ee708da150203 units=9c3cf438a6f7b976 seed=e3de1b53c582765a
CREATE TABLE ma (id INT PRIMARY KEY, b_id INT, FOREIGN KEY (b_id) REFERENCES mb (id) ON DELETE CASCADE)
CREATE TABLE mb (id INT PRIMARY KEY, a_id INT, FOREIGN KEY (a_id) REFERENCES ma (id) ON DELETE CASCADE)
CREATE VIEW v AS SELECT a.id, b.id AS b FROM ma a JOIN mb b ON b.id = a.b_id AND a.id = b.a_id
-- = Spj build=2bbcf93e68cdcfa2 refresh=5bec0ee37bb45f23 chunk-units=5c04c4d8b8b88c3f units=985172bf176655ca seed=4230fe04bbe8e45d
CREATE VIEW v AS SELECT k.id, k.qty, p.name FROM kids k LEFT JOIN pars p ON p.id = k.par_id WHERE p.id IS NULL OR p.active = 1
-- = Spj build=9a3aad6e8ed07425 refresh=662939f52ff30eb4 chunk-units=e9fcb193954004b8 units=dc44f7979f6a94fd lookup=4dd7682453a5f4a9 hop=97526520ca51edd9 seed=d232564ef602f03e
CREATE VIEW v AS SELECT a OR 1 AS v FROM t
-- = Spj build=8479768ef8d4d15f refresh=53f2e2cc473313f3 chunk-units=7062c30f9ccee714 units=246ebd9a496e4735
CREATE TABLE t_a (k INT PRIMARY KEY, x INT)
CREATE TABLE t_b (k INT PRIMARY KEY, y INT)
CREATE VIEW v AS SELECT * FROM t_a JOIN t_b USING (k)
-- = Spj build=35426d81eaffc943 refresh=7f6301f978f4d48b chunk-units=137a44b64bdfef3c units=f2d55caa67f9eca1
CREATE VIEW v AS SELECT * FROM t_a LEFT JOIN t_b USING (k)
-- = Spj build=367d23e0c9ac2e00 refresh=1b43cf229e6595b2 chunk-units=182dbab4eba95643 units=aa36569704844305
CREATE VIEW v AS SELECT * FROM t_a NATURAL JOIN t_b
-- = Spj build=092ecaf6459116a2 refresh=648e4b052f71cb49 chunk-units=d2d88360b749bcb9 units=5a15bb4fb41997df
CREATE VIEW v AS SELECT * FROM t_a RIGHT JOIN t_b USING (k)
-- = Spj build=8c6af948d07973af refresh=c879f1efa5622fdb chunk-units=3a24062e28ff1d6d units=51ebb191f20599e7
CREATE VIEW v AS SELECT t_a.x AS ax, * FROM t_a JOIN t_b USING (k)
-- = Spj build=7cf3e3cac452a074 refresh=c58add00ddb75c62 chunk-units=137a44b64bdfef3c units=f2d55caa67f9eca1
CREATE VIEW v AS SELECT * FROM t_a JOIN (SELECT k, y FROM t_b) d USING (k)
-- = Full("SELECT * over a USING or NATURAL join (shared columns are coalesced): list the columns") full=d64d9f241e2f15f8
CREATE VIEW v AS SELECT t_a.*, y FROM t_a JOIN t_b USING (k)
-- = Spj build=ff7357e596494568 refresh=40289393eaa5ef10 chunk-units=137a44b64bdfef3c units=f2d55caa67f9eca1
CREATE VIEW v AS SELECT k, x, y FROM t_a LEFT JOIN t_b USING (k)
-- = Spj build=1eb52466cb2d24e8 refresh=c97a6b99ef37ebda chunk-units=b6a6df5b7b3f2773 units=969c7303c9aa70fe
CREATE VIEW v AS SELECT id FROM orders ORDER BY total DESC LIMIT 2
-- = Global build=c4b476cf2f800768
CREATE VIEW v AS SELECT id FROM orders ORDER BY total * 2 DESC LIMIT 2
-- = Global build=d6e5235e91ece25a
CREATE VIEW v AS SELECT id FROM orders ORDER BY -total LIMIT 2
-- = Global build=a8b9ce63dcfa1fcb
CREATE VIEW v AS SELECT id FROM orders ORDER BY ABS(total) DESC, id LIMIT 2
-- = Global build=b57b6a323597735a
CREATE VIEW v AS SELECT id FROM orders ORDER BY total DESC LIMIT 1 OFFSET 1
-- = Global build=7e5b8d613fe7f27a
CREATE VIEW v AS SELECT customer_id FROM orders GROUP BY customer_id ORDER BY SUM(total) DESC LIMIT 2
-- = Global build=27abecaf2a7fa4fc
CREATE VIEW v AS SELECT o.id FROM orders o JOIN customers c ON c.id = o.customer_id ORDER BY c.name DESC, o.id LIMIT 2
-- = Global build=69e5208bcb825b4f
CREATE VIEW v AS SELECT id, total * 2 AS t FROM orders ORDER BY t DESC LIMIT 2
-- = Global build=df214c8851d34035
CREATE VIEW v AS SELECT id, status FROM orders ORDER BY 2 DESC LIMIT 2
-- = Global build=495c17685cb4ac67
CREATE VIEW v AS SELECT id, SUM(total) OVER (PARTITION BY customer_id ORDER BY status) AS s FROM orders
-- = Grouped build=9bb3164c5c7022dc refresh=6407505c28cec4c4 chunk-units=89c84453945d549f units=22d8dfdcb94800d6
CREATE VIEW v AS SELECT id, customer_id, ROW_NUMBER() OVER w AS rn, SUM(total) OVER w AS run FROM orders WINDOW w AS (PARTITION BY customer_id ORDER BY id)
-- = Grouped build=acfc7eb88b0a70c5 refresh=fb23a710ecde1d24 chunk-units=89c84453945d549f units=22d8dfdcb94800d6
CREATE VIEW v AS SELECT id, SUM(total) OVER (w ORDER BY id) AS run FROM orders WINDOW w AS (PARTITION BY customer_id)
-- = Grouped build=bbc0554e43de81ed refresh=a2032941015ad04c chunk-units=89c84453945d549f units=22d8dfdcb94800d6
CREATE VIEW v AS SELECT id, ROW_NUMBER() OVER w AS rn FROM orders WINDOW w AS (ORDER BY id)
-- = Global build=0611c3a0cd31cb7b
CREATE TABLE t_c (k INT PRIMARY KEY, x INT, y INT, z INT)
CREATE VIEW v AS SELECT a.k, c.k AS ck FROM t_a a JOIN t_c c ON c.k = a.k
-- = Spj build=ea77f5b725f56433 refresh=711e58c5698dcb99 chunk-units=0a07325c96109878 units=0bba9cc6deb56ad4
CREATE VIEW v (k1, k2) AS SELECT a.k, c.k FROM t_a a JOIN t_c c ON c.k = a.k
-- = Spj build=7aeec34d9bde491c refresh=4eb949fd3bd9ba4d chunk-units=0a07325c96109878 units=0bba9cc6deb56ad4
CREATE VIEW v AS SELECT * FROM t_a JOIN t_c USING (k, x)
-- = Spj build=7c5cb24db29f1920 refresh=ad834533b220d0a3 chunk-units=e6598b8f267df0d9 units=1d8b661bbf3728ab
CREATE VIEW v AS SELECT note, a FROM skus
-- = Spj build=db2a858f0e6f0ab1 refresh=738ee42f6eec6d5f chunk-units=ea6ccc45b4125266 units=5554c93b3fd94db9
CREATE VIEW v AS SELECT o.id, s.note FROM orders o JOIN skus s ON s.code = o.status
-- = Spj build=af1d364462bdd2d2 refresh=5bee1e41bddfac15 chunk-units=cec4145c2cf46c89 units=b6b86181aaf0bc05 keys=d994c3873c607f3f hop=08ef98e47315042d
CREATE VIEW v AS SELECT DISTINCT code, note, s FROM skus
-- = Grouped build=9ddf5a7afa602ba3 refresh=678aab8059509657 chunk-units=14a50faf97beb8ae units=20d49bc096732fe9
CREATE VIEW v AS SELECT DISTINCT a, b, note FROM skus
-- = Grouped build=a8067cbdfb077ded refresh=439ef03430c1a42c chunk-units=0ecd57afc3459052 units=bb668933ca561bf2
CREATE VIEW v AS SELECT g, s FROM skus WHERE g > 1
-- = Spj build=84e3d40f97db89c8 refresh=d8e6014f113fc36a chunk-units=8560650c59980b5e units=5e0719e911445294
CREATE VIEW v AS SELECT DISTINCT g FROM skus
-- = Grouped build=21facfff7774c7c0 refresh=d01f30bc78a8ff96 chunk-units=2f406ac0815bc56e units=1aaae982690f798e
CREATE VIEW v AS SELECT g, s FROM skus
-- = Spj build=acaf54f8f8992060 refresh=6667b19ad59acfbf chunk-units=ea6ccc45b4125266 units=5554c93b3fd94db9
CREATE VIEW v AS SELECT g FROM skus
-- = Spj build=f17539550f2bba71 refresh=35cdb5e8a779bd85 chunk-units=ea6ccc45b4125266 units=5554c93b3fd94db9
CREATE VIEW v AS SELECT id, status FROM orders WHERE total > 10
-- = Spj build=9272e4b0966b2eea refresh=13f7323ef30a10c0 chunk-units=ae118fb4fbbe8b4c units=9057fe2af1de8758
CREATE VIEW v AS SELECT o.id, c.name, r.name AS region, i.qty FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id LEFT JOIN order_items i ON i.order_id = o.id
-- = Spj build=95033c03066fc5f2 refresh=5e2f3a600deb4384 chunk-units=ae4fa99a0edcba81 units=578d8251d17f3c6c keys=f32dfb1fda658962 hop=3fb7745880fdcd77
CREATE VIEW v AS SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id
-- = Spj build=b74a5a21ccd84d85 refresh=58a2aaa0f2c5f1c5 chunk-units=6b1ad5f432d1178d units=ed8c595b829baa02 keys=2dee7bc28612b26d hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT o.id, c.name FROM orders o JOIN customers c ON c.id IN (o.customer_id)
-- = Spj build=393328537648bcc9 refresh=adc686cbd7f14383 chunk-units=f2d2700d3ba9096e units=8c5257bc68d67470 keys=9a2942396a522bf0 hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer_id IN (c.id)
-- = Spj build=a6e2256a4395811d refresh=a4829789816cec3a chunk-units=1e47137a66299744 units=774b9990da695d32 keys=e9761ffaec6235c3 hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT o.id, c.name FROM orders o, customers c WHERE c.id IN (o.customer_id)
-- = Spj build=ff7291244bbbb569 refresh=a4633b090e3d4622 chunk-units=268ed8e5ef140728 units=614f6922569688ef keys=295a1307829ec21a hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT o.id, c.name, COUNT(*) n FROM orders o JOIN customers c ON c.id IN (o.customer_id) GROUP BY o.id, c.name
-- = Grouped build=099a5a07ce847994 refresh=7098a019436ab115 chunk-units=48564ca51dfa38b9 units=e72291b31203ba4b lookup=1a44cbd2c55c191c hop=88e6726f9416c6fd seed=6543314fe8388aec
CREATE VIEW x AS SELECT 1
-- = Full("no FROM clause") full=e004ebd5b5532a4b
CREATE VIEW v AS SELECT o.customer_id AS _key, o.id, o.status FROM orders o
-- = Spj build=d2156e1d97a8915a refresh=50edfa50a9519e70 chunk-units=e65ae1f1cf53ff56 units=6c62a713c2d8bc08
CREATE VIEW v AS SELECT c.id AS _key, o.id FROM orders o JOIN customers c ON c.id = o.customer_id
-- = Spj build=1c02b0b1ce1186cb refresh=66b97e72e981b0af chunk-units=6b1ad5f432d1178d units=ed8c595b829baa02 keys=2dee7bc28612b26d hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT c.id AS _key, o.id FROM customers c JOIN orders o ON c.id = o.customer_id
-- = Spj build=eab5a37757f28175 refresh=39426130c23a7a5c chunk-units=449c589e0bcae21f units=fce42fd24b517a9d seed=e37086300ee48df5
CREATE VIEW v AS SELECT c.id AS _key, o.id FROM orders o, customers c WHERE c.id = o.customer_id
-- = Spj build=79639de63fd03588 refresh=ac1f93c238bda4d7 chunk-units=5feec7fa5a085262 units=7cad1424d5178d7a keys=ce1a3d14a0ab577b hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT o.customer_id, o.status, COUNT(*) n FROM orders o GROUP BY o.customer_id, o.status
-- = Grouped build=9135245ce6f7748a refresh=6ace2bde118173f9 chunk-units=49c1f378b48cf042 units=16d5213901227d1d
CREATE VIEW v AS SELECT COUNT(*) n FROM orders
-- = Global build=13276e9dd6b3d0d7
CREATE VIEW v AS SELECT o.customer_id AS _key, o.id FROM orders o
-- = Spj build=3c70d55dc0d26264 refresh=03e4973d13e8623e chunk-units=e65ae1f1cf53ff56 units=6c62a713c2d8bc08
CREATE VIEW v AS WITH x AS (SELECT o.customer_id AS k, o.id FROM orders o) SELECT k AS _key, id FROM x
-- = Spj build=40bfd9f9d57ee840 refresh=adf9eb7f336d2c03 chunk-units=c29ccd905682d514 units=9076f177a3a6ba1d
CREATE VIEW v (k, idcol) AS SELECT o.customer_id, o.id FROM orders o
-- = Spj build=df925dbdb08dc958 refresh=badfd98a41701f94 chunk-units=e65ae1f1cf53ff56 units=6c62a713c2d8bc08
CREATE VIEW v AS SELECT o.customer_id, o.status, ROW_NUMBER() OVER (PARTITION BY o.customer_id ORDER BY o.id) rn FROM orders o
-- = Grouped build=6e4061b05f8a8fc1 refresh=dd7660f65eb66a25 chunk-units=847ffb105f277244 units=37f4172cf6e9b6e8
CREATE VIEW v AS SELECT o.customer_id, o.status FROM orders o
-- = Spj build=bc5c96035f295ca1 refresh=2316dcc7557d7f60 chunk-units=c3919e8d92d571cf units=690dd46125ca2122
CREATE VIEW v AS SELECT DATE(o.note) d, UPPER(o.status) u, o.id FROM orders o GROUP BY DATE(o.note), o.id
-- = Grouped build=a7d2bd62934fdb69 refresh=48fe38ea349bf076 chunk-units=e191050854d3a5de units=74f69cf3c5f87b47
CREATE VIEW v AS SELECT DATE(o.note) d, o.id, ROW_NUMBER() OVER (PARTITION BY DATE(o.note), o.id ORDER BY o.id) rn FROM orders o
-- = Grouped build=e953ee295b315b28 refresh=96f9b4d0638d1fed chunk-units=b7f1d2d7eaae2b2d units=ec2023d570cbacab
CREATE VIEW v AS SELECT o.id FROM orders o
-- = Spj build=648e69ec05235f38 refresh=1f108a33ecb42085 chunk-units=e65ae1f1cf53ff56 units=6c62a713c2d8bc08
CREATE VIEW v AS SELECT o.customer_id AS cust, COUNT(*) n, SUM(i.qty * i.price) amt FROM orders o JOIN order_items i ON i.order_id = o.id GROUP BY cust HAVING n > 1
-- = Grouped build=127f0eb3c08d50f4 refresh=1e2f62932295f2aa chunk-units=21a83f945cd78079 units=18dc7009bae12309 lookup=bd367f4175254ad5 hop=4b739aeb4cc4d078
CREATE VIEW v AS SELECT c.id, c.name, COUNT(*) FROM orders o JOIN customers c ON c.id = o.customer_id GROUP BY c.id, c.name
-- = Grouped build=3f554eb15bddf229 refresh=b1639d3e7fcacda8 chunk-units=be61627f7902e84d units=d9362884c9cf406a seed=6543314fe8388aec
CREATE VIEW v AS SELECT DATE(o.note) d, COUNT(*) FROM orders o GROUP BY 1
-- = Grouped build=c85262b54a0f80af refresh=e22c34c2be09b4ef chunk-units=46bc1282b34c1de9 units=994bd42d35d79ae4 lookup=5d9f52aaffcf2004
CREATE VIEW v AS SELECT COUNT(*) FROM orders
-- = Global build=5d7eb02f34f69dda
CREATE VIEW v AS SELECT id FROM orders LIMIT 5
-- = Full("LIMIT without ORDER BY") full=ed8f55ed72617059
CREATE VIEW v AS SELECT id FROM orders UNION SELECT id FROM customers
-- = Full("set operation (UNION/INTERSECT/EXCEPT)") full=36d40406bebbe650
CREATE VIEW v AS SELECT id FROM orders WHERE customer_id IN (SELECT id FROM customers)
-- = Spj build=bd01d6e3b4925bd4 refresh=8833063d7fad5134 chunk-units=784b1f2cffa4b3a9 units=fa2ff35122f892e4 keys=ff67f060c07710ba hop=d483ac866d8d4d49 seed=e37086300ee48df5
CREATE VIEW v AS SELECT id, NOW() FROM orders
-- = Full("non-deterministic function NOW") full=161aa8b166bc8521
CREATE VIEW v AS SELECT o.id FROM customers c RIGHT JOIN orders o ON o.customer_id = c.id
-- = Spj build=a01363f92a23295b refresh=e41f5a696bfd264f chunk-units=cf59c1adea03f697 units=bb76a769c839a747 keys=04adb6601c98cbeb hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v (a, b, c) AS SELECT r.*, 1 FROM regions r
-- = Spj build=73703b49c6dac755 refresh=bea409cc2810fca7 chunk-units=c7bcfe4ea86f9e34 units=fc34ac95fe4fd3bd
CREATE VIEW v AS SELECT i.order_id, i.line, o.status FROM order_items i JOIN orders o ON o.id = i.order_id
-- = Spj build=7ba5450694fb9572 refresh=0dc252c8eb241e4f chunk-units=398f3014830e1552 units=caf6d02553b45902 keys=705072c4f14a0faf hop=667c8c2741fbd38b
CREATE VIEW v AS SELECT o.id, o.status FROM orders o JOIN customers c ON c.id = o.customer_id
-- = Spj build=81481ffe43cb7b15 refresh=c8a5e1d67a76398e chunk-units=6b1ad5f432d1178d units=ed8c595b829baa02 keys=2dee7bc28612b26d hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT r.id, c.name FROM regions r JOIN customers c ON c.region_id = r.id
-- = Spj build=3ae31cef93dad397 refresh=3bc5041dc128a8fb chunk-units=0383a3563ca1505f units=9855f00290b5c4c0
CREATE VIEW v (cust, cnt) AS SELECT customer_id, COUNT(*) n FROM orders GROUP BY customer_id HAVING n > 1
-- = Grouped build=abfdfa3025bf67bf refresh=7154ba80afc18278 chunk-units=aad0604bf08ef00a units=7305ccc0a16c7a6e
CREATE VIEW v AS SELECT id FROM orders ORDER BY total DESC LIMIT 3
-- = Global build=ad351c083ff68821
CREATE VIEW v AS SELECT id FROM orders LIMIT 3
-- = Full("LIMIT without ORDER BY") full=58cb092dfab3bb47
CREATE VIEW v AS SELECT id FROM orders ORDER BY total
-- = Spj build=9df82ebdcac199a5 refresh=b3687fdcbeed2db5 chunk-units=903bb4fe2aa98ddc units=7ad9676d729b58a0
CREATE VIEW v AS WITH big AS (SELECT id FROM orders WHERE total > 5) SELECT id FROM big
-- = Spj build=c2fa09edb44e9ecb refresh=255ea8ea0a8e693f chunk-units=35b4fbb88f32ce93 units=da889ecf0988821e
CREATE VIEW v AS SELECT id, customer_id, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY id) AS rn, SUM(total) OVER w AS run FROM orders WINDOW w AS (PARTITION BY customer_id, status ORDER BY id)
-- = Grouped build=4cc87b4040f69afb refresh=36cd985858e42d93 chunk-units=89c84453945d549f units=22d8dfdcb94800d6
CREATE VIEW v AS SELECT id, RANK() OVER (ORDER BY total DESC) AS r FROM orders
-- = Global build=191f7a3c527f09af
CREATE VIEW v AS SELECT customer_id, SUM(total), RANK() OVER (ORDER BY SUM(total)) FROM orders GROUP BY customer_id
-- = Global build=7134e527ed5f6d2b
CREATE VIEW v AS SELECT id, ROW_NUMBER() OVER (PARTITION BY id, status ORDER BY id) AS rn FROM orders
-- = Grouped build=c06a2c1fecc8c3ae refresh=3efd8b43175b3d76 chunk-units=baa07acdf6ff2eb4 units=e8879c0fc0bb4ab4
CREATE VIEW v AS SELECT o.id, ROW_NUMBER() OVER (PARTITION BY o.id, c.name ORDER BY o.id) AS rn FROM orders o JOIN customers c ON c.id = o.customer_id
-- = Grouped build=83755d37598ce40c refresh=25e2eef3846b249d chunk-units=5b7e485b05ae8ce7 units=9fd51df7818992a5 lookup=cd28ee0870732c46 hop=88e6726f9416c6fd seed=6543314fe8388aec
CREATE VIEW v AS SELECT msg, LENGTH(msg) AS n FROM logs WHERE msg <> ''
-- = Spj build=5a3d47967b7b2e82 refresh=44b97f0ff2861597 chunk-units=9efa1b875789847f units=d1f7138a17487f6e
CREATE VIEW v AS SELECT i.order_id, COUNT(*) FROM orders o LEFT JOIN order_items i ON i.order_id = o.id GROUP BY i.order_id
-- = Full("group key on the NULL side of a LEFT JOIN") full=6c2fa66c5342d899
CREATE VIEW v AS SELECT COALESCE(c.name, '?') n, COUNT(*) FROM orders o LEFT JOIN customers c ON c.id = o.customer_id GROUP BY n
-- = Full("group key on the NULL side of a LEFT JOIN") full=d48a9757734e53b4
CREATE VIEW v AS SELECT o.id FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE c.id IS NULL AND o.total > 0
-- = Spj build=df29edcb77b91b04 refresh=fdcfe54ba87a4494 chunk-units=e2d44aa4bacb691e units=8dbacae283cfdaae lookup=bb819e32f56c6520 hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT o.id FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE IFNULL(c.name, 'x') = 'x'
-- = Spj build=867e4fad834bac2e refresh=eb105ba77208d88b chunk-units=cb40687dcf1c2f5c units=7c10fffb9e1dd4cc lookup=b23e30ef4caa739f hop=50b16e32ae35cfbb seed=6543314fe8388aec
CREATE VIEW v AS SELECT o.id FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE c.name = 'a' OR o.total > 1
-- = Spj build=a21b31f5715456ab refresh=fb12a9908ff328d0 chunk-units=7226d80222c3f316 units=f885ebbec606a2d7 lookup=b23e30ef4caa739f hop=50b16e32ae35cfbb seed=6543314fe8388aec
CREATE VIEW v AS SELECT o.id, c.name, COUNT(*) FROM orders o LEFT JOIN customers c ON c.id = o.customer_id GROUP BY o.id, c.name
-- = Grouped build=c37dc99db3ce3253 refresh=c1892ec04c88d540 chunk-units=09212715572bdad9 units=ee2b3ae23f1599ca lookup=cd28ee0870732c46 hop=88e6726f9416c6fd seed=6543314fe8388aec
CREATE VIEW v AS SELECT o.id, c.name FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE c.name LIKE 'a%' AND UPPER(c.name) <> 'B' AND c.region_id IN (1, 2)
-- = Spj build=854266ee079ba7b4 refresh=357d276c275413c6 chunk-units=f990d836e133f81d units=9b43202ad8ba20a2 keys=a2234a9fea20898a presence=6036412fddf2465d hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT o.id, COUNT(i.line) n FROM orders o LEFT JOIN order_items i ON i.order_id = o.id GROUP BY o.id HAVING COUNT(i.line) = 0
-- = Grouped build=9e36f232ca6ed7e4 refresh=6622af8c701358ee chunk-units=e82512fa5c9d26fd units=ebdd01c237bfdee2
CREATE TABLE codes (code VARCHAR(20) PRIMARY KEY, v INT)
CREATE TABLE refs (id INT PRIMARY KEY, code VARCHAR(9) CHARACTER SET latin1 COLLATE latin1_swedish_ci, code_int INT)
CREATE VIEW v AS SELECT c.code, r.id FROM codes c JOIN refs r ON r.code_int = c.code
-- = Spj build=8ddc3f2b69410598 refresh=13f72df3566a490e chunk-units=4e6daf309c6790a3 units=584b07a3c095deab keys=ba63b18357777336
CREATE VIEW v AS SELECT c.code, r.id FROM codes c JOIN refs r ON r.code = c.code
-- = Spj build=7eea7d2226b72f12 refresh=b598151f1a100fda chunk-units=035bc279f4894ada units=526a02b34040fb57 keys=9adcf502563b2750
CREATE VIEW v AS SELECT c.code, r.id FROM codes c JOIN refs r ON r.code_int = c.v
-- = Spj build=27b38edbbfbdeb2a refresh=8769d85c0cf0f491 chunk-units=e7a98ed3f3790572 units=3f8ae2c085474848 keys=531f2a7ef468fb7e hop=45e2a9531975358c
CREATE VIEW v AS SELECT id FROM orders WHERE MATCH(note) AGAINST ('x')
-- = Full("MATCH ... AGAINST") full=66dbbc0e6b410dbf
CREATE VIEW v AS SELECT o.id, c.name FROM orders o CROSS JOIN regions c
-- = Full("table `regions` contributes to every row (no join condition)") full=9e7a757a0201bb2f
CREATE VIEW v AS SELECT o.id, r.name FROM orders o JOIN regions r
-- = Full("table `regions` contributes to every row (no join condition)") full=a2f30d14b97adda9
CREATE TABLE docs (id INT PRIMARY KEY, grp INT, doc JSON, flags BIT(8))
CREATE VIEW v AS SELECT doc, COUNT(*) FROM docs GROUP BY doc
-- = Grouped build=fb91503fe4cd414c refresh=503ddfbf86dc7c55 chunk-units=a388379d45e0a025 units=0dcda9e9045db4ff lookup=72395474e32e83b9
CREATE VIEW v AS SELECT JSON_EXTRACT(doc, '$.a') k, COUNT(*) FROM docs GROUP BY k
-- = Full("group key `JSON_EXTRACT(doc, '$.a')` is a JSON value computed by a function (MariaDB compares it as JSON, its unit filter as text): group by the column, or by its text with ->> / JSON_UNQUOTE") full=a8aecd459f26e50c
CREATE VIEW v AS SELECT doc->'$.a' k, COUNT(*) FROM docs GROUP BY k
-- = Full("group key `doc -> '$.a'` is a JSON value computed by a function (MariaDB compares it as JSON, its unit filter as text): group by the column, or by its text with ->> / JSON_UNQUOTE") full=1b23f78d8b2bd491
CREATE VIEW v AS SELECT doc->>'$.a' k, COUNT(*) FROM docs GROUP BY k
-- = Grouped build=e128b18800fe5a00 refresh=54e73aaa7a2c3dcc chunk-units=1a006915726d6762 units=b6d56482e6d91c6b lookup=396a56346d1c8cc7
CREATE VIEW v AS SELECT flags, COUNT(*) FROM docs GROUP BY flags
-- = Grouped build=caa555f6e39f02c6 refresh=98f08615276770ab chunk-units=4803bc2ade5859a4 units=34fd0b4bac4e8520
CREATE VIEW v AS SELECT id, my_fn(total), app.calc(id) FROM orders WHERE UPPER(status) = 'X'
-- = Full("unknown function MY_FN: not a built-in lazyview knows to be deterministic on this server") full=465d8e76e5023d53
CREATE VIEW v AS SELECT id, status FROM orders WHERE status = 'a\'b' OR status LIKE 'x\_y' OR note = '\\n'
-- = Spj build=d7cb9c385c477269 refresh=6763227ba403c4ce chunk-units=9c3abcd3180cb739 units=621d469037caf8bf
CREATE VIEW v AS SELECT CONCAT(status, '\\n') k, COUNT(*) FROM orders GROUP BY k
-- = Grouped build=3ec7edb36397a1ea refresh=62fb0727b2cb9efe chunk-units=de8f61e451f0ae96 units=5f91d688296c333d lookup=111a45e3b9995bfb
CREATE VIEW v AS␊  SELECT DISTINCT CONCAT(status, '\\n')  FROM orders WHERE note = 'it''s' -- tail␊ WITH CHECK OPTION;
-- = Grouped build=05d9d8f07fb18998 refresh=f8c788a8e8cc86cf chunk-units=68b0aeb3e95f6291 units=ca2830a92f4369fd lookup=49fd6c5221231f9d
CREATE VIEW v AS SELECT DISTINCT CONCAT(status, '\\n')  FROM orders WHERE note = 'it''s'
-- = Grouped build=05d9d8f07fb18998 refresh=f8c788a8e8cc86cf chunk-units=68b0aeb3e95f6291 units=ca2830a92f4369fd lookup=49fd6c5221231f9d
CREATE TABLE devices (id UUID PRIMARY KEY, ip INET6, name VARCHAR(20), pos POINT)
CREATE VIEW v AS SELECT id, name FROM devices
-- = Full("UUID column `devices`.`id` decides which rows match, but its binlog value cannot be compared with its SQL value") full=859b86b8eb840730
CREATE TABLE hits (n INT PRIMARY KEY, ip INET6, v4 INET4)
CREATE VIEW v AS SELECT ip, COUNT(*) FROM hits GROUP BY ip
-- = Full("INET6 column `hits`.`ip` decides which rows match, but its binlog value cannot be compared with its SQL value") full=b34e3bbb43aae252
CREATE VIEW v AS SELECT h.n, d.name FROM hits h JOIN devices d ON d.ip = h.ip
-- = Full("INET6 column `hits`.`ip` decides which rows match, but its binlog value cannot be compared with its SQL value") full=3f2956a128a596a2
CREATE VIEW v AS SELECT n FROM hits WHERE v4 > '10.0.0.0'
-- = Full("INET4 column `hits`.`v4` decides which rows match, but its binlog value cannot be compared with its SQL value") full=fbd8f6a575dc96c9
CREATE VIEW v AS SELECT n, ip, v4 FROM hits
-- = Spj build=0d444d8fd7ca12c0 refresh=18ce9baf823a8a84 chunk-units=b52b2da321c065d9 units=a3177274b5160924
CREATE VIEW v AS SELECT COUNT(*) FROM hits WHERE ip IS NOT NULL
-- = Global build=e99217a2ce0ebc4a
CREATE VIEW v AS SELECT db.orders.id, db.customers.name, db.orders.total + 1 FROM db.orders JOIN db.customers ON db.customers.id = db.orders.customer_id WHERE db.customers.name <> 'x' AND db.orders.total > 0
-- = Spj build=b7e9d5a6902f8534 refresh=211631b91868dbae chunk-units=c0c17ea5a4bb79b0 units=8c1a622bc3675fb1 keys=b9b38a2ff4c3ff24 hop=d483ac866d8d4d49 seed=e37086300ee48df5
CREATE VIEW v AS SELECT db.orders.customer_id c, COUNT(*) FROM orders GROUP BY db.orders.customer_id
-- = Grouped build=e9ff8ac66c51022d refresh=2fb7a5e1bb09dbc0 chunk-units=7dc660992632e9d3 units=1a0c8a05f0667801
CREATE VIEW v (st) AS SELECT DISTINCT status FROM orders
-- = Grouped build=91636aef48cb6981 refresh=3d2a1cd9b3e0afcc chunk-units=e5e48541e973f46d units=c0b06f62540c5970
CREATE VIEW v AS WITH `_lv_cols` (`st`) AS (SELECT DISTINCT status FROM orders) SELECT * FROM `_lv_cols`
-- = Grouped build=167b4bb106220a10 refresh=8012674f2dc416ff chunk-units=69d06250ca8552db units=78cd17036f659369
CREATE VIEW v (x, y) AS SELECT id, status AS s FROM orders UNION ALL SELECT id, name FROM customers ORDER BY s LIMIT 2
-- = Full("ORDER BY … LIMIT over a UNION ALL") full=eeab8df16d94bf36
CREATE VIEW v AS WITH `_lv_cols` (`x`, `y`) AS (SELECT id, status AS s FROM orders UNION ALL SELECT id, name FROM customers ORDER BY s LIMIT 2) SELECT * FROM `_lv_cols`
-- = Full("UNION ALL in CTE `_lv_cols` (needs branch plans)") full=eeab8df16d94bf36
CREATE VIEW v (a, b) AS SELECT DISTINCT * FROM regions
-- = Grouped build=882ceca14979e1e5 refresh=b1dae59e64428738 chunk-units=72ea132f83668fe8 units=0bb95a52a0410da0
CREATE VIEW v (a, b, c) AS SELECT DISTINCT r.*, c.id FROM regions r JOIN customers c ON c.region_id = r.id
-- = Grouped build=3c89e19ad597edfc refresh=97ab88a59c7b915c chunk-units=fdd498099e4ebc7d units=59563f9c5d95ef03 lookup=fd8cbf6d3188a59f hop=af201cf850670c67 seed=e37086300ee48df5
CREATE TABLE d (id INT PRIMARY KEY, c_id INT, num INT)
CREATE VIEW v (a, b, c, d) AS SELECT DISTINCT * FROM regions JOIN customers USING (id)
-- = Grouped build=44033976638c0b25 refresh=f18194616b668032 chunk-units=00a96a9e2650da73 units=220e464c283407ef seed=6543314fe8388aec
CREATE VIEW v (a, b) AS SELECT id, name FROM regions
-- = Spj build=86e154f1b8bbd232 refresh=f333c168aa26e071 chunk-units=c1ae5a997418cb57 units=5a49e8d0121be8fe
CREATE VIEW v (up, n) AS SELECT id, UPPER(name) FROM regions
-- = Spj build=5e1c2599fa08f6b7 refresh=b3c99525f052a573 chunk-units=c1ae5a997418cb57 units=5a49e8d0121be8fe
CREATE VIEW v AS SELECT id, name FROM regions
-- = Spj build=86e154f1b8bbd232 refresh=f333c168aa26e071 chunk-units=c1ae5a997418cb57 units=5a49e8d0121be8fe
CREATE VIEW v (a, b) AS SELECT id, name FROM regions; CREATE INDEX i_a ON v (a); CREATE INDEX i_b ON v (b)
-- = Spj build=86e154f1b8bbd232 refresh=f333c168aa26e071 chunk-units=c1ae5a997418cb57 units=5a49e8d0121be8fe
CREATE VIEW v (a, b) AS SELECT id, name FROM regions; CREATE INDEX i_id ON v (id)
-- = Spj build=86e154f1b8bbd232 refresh=f333c168aa26e071 chunk-units=c1ae5a997418cb57 units=5a49e8d0121be8fe
CREATE VIEW v (a, b) AS SELECT id, name FROM regions; CREATE INDEX i_a ON v (A)
-- = Spj build=86e154f1b8bbd232 refresh=f333c168aa26e071 chunk-units=c1ae5a997418cb57 units=5a49e8d0121be8fe
CREATE VIEW v AS SELECT id, name FROM regions; CREATE INDEX i ON v (name)
-- = Spj build=86e154f1b8bbd232 refresh=f333c168aa26e071 chunk-units=c1ae5a997418cb57 units=5a49e8d0121be8fe
CREATE VIEW v AS SELECT * FROM regions; CREATE INDEX i ON v (whatever)
-- = Spj build=fd57a32b1b6599c5 refresh=67d15bce0c058d48 chunk-units=d07b6b95e96db158 units=bfb608ea0ad132d1
CREATE VIEW v (a, b) AS SELECT * FROM regions; CREATE INDEX i_a ON v (a); CREATE INDEX i_id ON v (id)
-- = Spj build=fd57a32b1b6599c5 refresh=67d15bce0c058d48 chunk-units=d07b6b95e96db158 units=bfb608ea0ad132d1
CREATE VIEW v AS SELECT id, CONCAT(status,'-',note), CASE WHEN total > 1 THEN 'y' ELSE 'n' END, id+customer_id, IF(total>1,'y','n'), `status`, o.note, (total), 'it''s', total AS t, total /* c */ + 1, total␊  + 2, CONCAT(note, 'é—x'), CONCAT(status, '-', note, '-', status, '-', note, '-', status, '-', note, '-', status) FROM orders o
-- = Spj build=bda1b15df2500d8d refresh=23cca6f5f0e54a1e chunk-units=63fe289525998b5e units=bdcc58702da734f1
CREATE VIEW v AS SELECT SQL_NO_CACHE customer_id, COUNT( * ), count(*), SUM(total*2) FROM orders GROUP BY customer_id
-- = Grouped build=5d1aac87fbfbef49 refresh=46040eeb15655dba chunk-units=ee374e0ccabcd015 units=71ec14b07e0dc6bc
CREATE VIEW v AS SELECT r.*, LENGTH( name ) FROM regions r
-- = Spj build=8d8026d6f2794537 refresh=69d8aaf7b4bdc7eb chunk-units=c7bcfe4ea86f9e34 units=fc34ac95fe4fd3bd
CREATE VIEW v AS SELECT DISTINCT  COUNT( * ) , 'a' 'b' FROM orders
-- = Global build=cc2256383e10234c
CREATE VIEW v AS SELECT id /* a note */ FROM items
-- = Spj build=3cf321d7b27470e4 refresh=e85213926003a776 chunk-units=3277b33a78f62469 units=b1355ed87f02b2de
CREATE VIEW v AS SELECT id FROM items -- a note
-- = Spj build=3cf321d7b27470e4 refresh=e85213926003a776 chunk-units=3277b33a78f62469 units=b1355ed87f02b2de
CREATE VIEW v AS SELECT /*+ MAX_EXECUTION_TIME(1000) */ id FROM items
-- = Spj build=3cf321d7b27470e4 refresh=e85213926003a776 chunk-units=3277b33a78f62469 units=b1355ed87f02b2de
CREATE TABLE attr (id INT PRIMARY KEY, ent_id INT NOT NULL, v INT)
CREATE TABLE entity (id INT PRIMARY KEY, name VARCHAR(20), label VARCHAR(20), v INT)
CREATE VIEW v AS SELECT e.id, e.v, a.v AS av FROM entity e LEFT JOIN attr a ON a.id = e.id
-- = Spj build=8e0a8b3f4680da04 refresh=512c4be72fa6d845 chunk-units=3d58e9167ac76a91 units=8f633149aaea8fd1
CREATE VIEW v AS SELECT e.id, e.v, a.v AS av FROM entity e, attr a WHERE a.id = e.id
-- = Spj build=626e7d6ef9f5aa44 refresh=65e3774729025973 chunk-units=9705e087a6d23ffd units=f37508580bfa9d03
CREATE VIEW v AS SELECT e.id, e.v, a.v AS av FROM entity e JOIN attr a ON e.id = a.id
-- = Spj build=a7929ca5c88bfe69 refresh=bb22acbd8c21b266 chunk-units=c80480b61035bba4 units=57edc0ed126e9fe1
CREATE VIEW v AS SELECT e.id, e.v, a.v AS av FROM entity e LEFT JOIN attr a ON a.id IN (e.id)
-- = Spj build=9d880bd7bb5e03f1 refresh=0b1110af0150f8b2 chunk-units=5114daa4d263880d units=b6df88408f7625c2
CREATE VIEW v AS SELECT e.id, e.v, a.v AS av FROM entity e LEFT JOIN attr a ON e.id IN (a.id)
-- = Spj build=f0ece0ba1b747316 refresh=2a3986502d058afc chunk-units=68438825663d1ba5 units=250bb421758d8213
CREATE VIEW v AS SELECT e.id, e.v, p.v AS pv FROM entity e LEFT JOIN pair p ON p.a = e.id
-- = Spj build=046e8c7c92caebca refresh=7a0bd325a258c3da chunk-units=dcb09dd1794c2231 units=5f7f2111e753db7a
CREATE VIEW v AS SELECT e.id, p.v AS pv FROM entity e LEFT JOIN pair p ON p.a = e.id AND p.b = e.id
-- = Spj build=ffc869ca3dee9b9c refresh=dd2d6f0fb3ccb9de chunk-units=b5c9551ed740c83f units=99a728f63e2a9456
CREATE VIEW v AS SELECT e.id, a.v AS av FROM entity e LEFT JOIN attr a ON a.ent_id = e.id
-- = Spj build=fec2d1dfda6cb400 refresh=4da22ad42a616e03 chunk-units=70923a1dcf0b1d95 units=e759929537ef4f4b
-- src/analyzer/tests.rs
CREATE VIEW v AS SELECT DISTINCT r.*, c.id FROM regions r
-- = Full("internal analyzer error: duplicate column name `id` in the SELECT (the server refuses such a view): alias one of them") full=f3e931cc7827a524
-- src/analyzer/tests/catalog_formulations.rs
CREATE VIEW v AS WITH orders AS (SELECT * FROM orders) SELECT id FROM orders
-- = Spj build=5fbe36496483d6cf refresh=f1d2b575eed03583 chunk-units=a9252022aa86cc16 units=93eb0a177fdf6f00
CREATE VIEW v AS WITH RECURSIVE r AS (SELECT id FROM regions UNION ALL SELECT id FROM r) SELECT * FROM r JOIN db.r ON 1
-- = Full("recursive CTE `r`") full=8049111ba8afe775
CREATE VIEW v AS WITH a AS (SELECT id FROM orders), b AS (SELECT * FROM a) SELECT * FROM b WHERE id IN (SELECT id FROM customers)
-- = Spj build=61c9b49121555511 refresh=58c9a4e2f4d590a5 chunk-units=478d50102fd61bb2 units=0864b1fe83a11d78 seed=e37086300ee48df5
CREATE VIEW v AS SELECT o.id, c.name, `c`.`id` AS `_lv_a1_pk0` FROM orders o JOIN customers c ON c.id = o.customer_id
-- = Spj build=5aa2a2eb241e2d87 refresh=5f5bded4ba24c5a6 chunk-units=6b1ad5f432d1178d units=ed8c595b829baa02 keys=2dee7bc28612b26d hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT l.id FROM link l JOIN entity e ON e.id = l.ent_id WHERE e.id NOT IN (SELECT a.ent_id FROM attr a WHERE a.v > 5)
-- = Full("internal analyzer error: cannot resolve column l.id") full=a3c6f8019cc12a18
CREATE VIEW v AS SELECT l.id, `e`.`id` AS `_lv_a1_pk0` FROM link l JOIN entity e ON e.id = l.ent_id WHERE (NOT EXISTS (SELECT 1 FROM attr a WHERE (`a`.v > 5) AND (`a`.ent_id = e.id)))
-- = Full("subquery") full=ce06a7ae86754430
CREATE VIEW v AS SELECT l.id FROM link l LEFT JOIN entity e ON e.id = l.ent_id WHERE e.id NOT IN (SELECT a.ent_id FROM attr a WHERE a.v > 5)
-- = Full("internal analyzer error: cannot resolve column l.id") full=f3370a3f806210b7
CREATE VIEW v AS SELECT l.id FROM link l LEFT JOIN entity e ON e.id = l.ent_id WHERE ((NOT EXISTS (SELECT 1 FROM attr a WHERE (`a`.v > 5)) OR (e.id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM attr a WHERE (`a`.v > 5) AND (`a`.ent_id = e.id)) AND NOT EXISTS (SELECT 1 FROM attr a WHERE (`a`.v > 5) AND (`a`.ent_id IS NULL)))))
-- = Full("subquery") full=8552d0de28240787
CREATE TABLE item (id INT PRIMARY KEY, ent_id INT NOT NULL, v INT, FOREIGN KEY (ent_id) REFERENCES entity (id) ON DELETE CASCADE)
CREATE VIEW v AS SELECT e.id FROM entity e WHERE EXISTS (SELECT 1 FROM item i WHERE i.ent_id = e.id AND i.v > 5)
-- = Spj build=68dce97ccf38f0f7 refresh=f9a66deefad622c4 chunk-units=14a447264c40aee9 units=3aec16c5ff098030
CREATE VIEW v AS SELECT e.id FROM entity e WHERE (EXISTS (SELECT 1 FROM item i WHERE `i`.ent_id = e.id AND `i`.v > 5))
-- = Full("subquery") full=2d6ecfce35c95207
CREATE TABLE pair_item (id INT PRIMARY KEY, pa INT NOT NULL, pb INT NOT NULL, v INT, FOREIGN KEY (pa, pb) REFERENCES pair (a, b) ON DELETE CASCADE)
CREATE VIEW v AS SELECT p.a, p.b FROM pair p WHERE EXISTS (SELECT 1 FROM pair_item q WHERE q.pa = p.a AND q.pb = p.b)
-- = Spj build=09e85b61c4db8c5e refresh=9e2347f070800a55 chunk-units=579180eb03c15811 units=08a3ede04b645e70
CREATE VIEW v AS SELECT p.a, p.b FROM pair p WHERE (EXISTS (SELECT 1 FROM pair_item q WHERE `q`.pa = p.a AND `q`.pb = p.b))
-- = Full("subquery") full=7a93cc326cdaf0f6
CREATE VIEW v AS SELECT e.id, COUNT(*) AS n FROM entity e WHERE EXISTS (SELECT 1 FROM item i WHERE i.ent_id = e.id) GROUP BY e.id
-- = Grouped build=c66593ff1f20093f refresh=06e96bcb75154c08 chunk-units=ccc6a08d18a1e151 units=2f07995e70bf0a1a
CREATE VIEW v AS SELECT e.id, COUNT(*) AS n FROM entity e WHERE (EXISTS (SELECT 1 FROM item i WHERE `i`.ent_id = e.id)) GROUP BY e.id
-- = Full("subquery") full=28ebffe89e6c4da5
CREATE VIEW v AS SELECT o.id, o.status FROM orders o WHERE EXISTS (SELECT 1 FROM order_items i WHERE i.order_id = o.customer_id)
-- = Full("EXISTS subquery over `order_items`: the units a cascade from `orders` changes are not known") full=2667f4b57d8ea05f
CREATE VIEW v AS SELECT o.id, o.status FROM orders o WHERE NOT EXISTS (SELECT 1 FROM logs l WHERE l.msg = o.status)
-- = Spj build=f8bb83844aa68227 refresh=a51d0893c827ff7c chunk-units=14836f444321592c units=c20ca20169bce503 lookup=9e9da6aeefe49a44
CREATE VIEW v AS SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id WHERE o.id IN (SELECT i.order_id FROM order_items i WHERE i.qty > 1)
-- = Spj build=5902cb9bb32809ea refresh=ff3c14acb9e05a25 chunk-units=934c117f4acfabeb units=e15a5668ac7f6aed keys=f130eec88645983b hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT o.id, i.qty FROM orders o JOIN order_items i ON i.order_id = o.id WHERE EXISTS (SELECT 1 FROM customers c WHERE c.id = o.customer_id)
-- = Spj build=6b54bdc18bfae322 refresh=c8323a5b25e624cc chunk-units=a930c6f3f7fb69aa units=bb4c1de069f7f03a keys=a9b1c0b413e48b12 hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT e.id FROM entity e WHERE NOT EXISTS (SELECT 1 FROM attr a WHERE a.v > 5 AND a.ent_id = e.id)
-- = Spj build=63e5802784d9fbb9 refresh=775a9439af827fd7 chunk-units=4bd1d93ac0231689 units=26e3acd730f3b896
CREATE TABLE attr_n (id INT PRIMARY KEY, ent_id INT, v INT)
CREATE VIEW v AS SELECT e.id FROM entity e WHERE e.id NOT IN (SELECT a.ent_id FROM attr_n a WHERE a.v > 5)
-- = Spj build=378b9423aee9dc71 refresh=fba0512223ec650f chunk-units=b3707ea6db491b53 units=3e9b6ea584d1641b lookup=d810fa679ed03cec
CREATE VIEW v AS SELECT e.id FROM entity e WHERE EXISTS (SELECT 1 FROM item i WHERE e.id = i.ent_id AND i.v > 5)
-- = Spj build=8402b7fa37040abc refresh=9e48949ce6a67cd1 chunk-units=124cebae799a20aa units=46b2f2a2dfe574f9
CREATE VIEW v AS SELECT e.id FROM entity e WHERE e.id IN (SELECT i.ent_id FROM item i WHERE i.v > 5)
-- = Spj build=ac427a73cb2e931f refresh=695bc417b55d9919 chunk-units=f9614b458f9bb262 units=8170865b3385e129
CREATE TABLE t (id INT PRIMARY KEY, a INT, e INT, k1 INT, k2 VARCHAR(10), big BIGINT UNSIGNED, amount DECIMAL(12,4), s VARCHAR(20), price DECIMAL(10,2), total INT, note TEXT, customer_id INT, n INT)
CREATE VIEW v AS WITH t AS (SELECT e.id AS eid FROM entity e) SELECT t.eid FROM t WHERE EXISTS (SELECT 1 FROM item i WHERE i.ent_id = t.eid AND i.v > 5)
-- = Spj build=ecf31475cbabfbcd refresh=e08c261ad11d98c6 chunk-units=88240e943a36438c units=72ff4d2c0ebeb103
CREATE VIEW v AS SELECT x.eid FROM (SELECT e.id AS eid FROM entity e) x WHERE EXISTS (SELECT 1 FROM item i WHERE i.ent_id = x.eid AND i.v > 5)
-- = Spj build=ecf31475cbabfbcd refresh=e08c261ad11d98c6 chunk-units=88240e943a36438c units=72ff4d2c0ebeb103
CREATE VIEW v AS SELECT p.a, p.b FROM pair p WHERE EXISTS (SELECT 1 FROM pair_item q WHERE p.b = q.pb AND p.a = q.pa)
-- = Spj build=86f42d0a9e210cad refresh=349e8eacb7334fe9 chunk-units=4c2c2cbcddf43ebd units=30064da2f531f1cc
CREATE VIEW v AS SELECT e.id FROM entity e JOIN link l ON l.ent_id = e.id WHERE EXISTS (SELECT 1 FROM item i WHERE i.ent_id = e.id)
-- = Full("internal analyzer error: cannot resolve column l.ent_id") full=e12472d160a99b0b
CREATE VIEW v AS SELECT e.id FROM entity e, link l WHERE l.ent_id = e.id AND EXISTS (SELECT 1 FROM item i WHERE i.ent_id = e.id)
-- = Full("internal analyzer error: cannot resolve column l.ent_id") full=d97f489e823cdac4
CREATE VIEW v AS SELECT e.v FROM entity e WHERE EXISTS (SELECT 1 FROM item i WHERE i.ent_id = e.id)
-- = Spj build=320398de2f0406fe refresh=bcd4163cac5e94a8 chunk-units=10f74deba57207e1 units=130d5e7c7357a6a4
CREATE VIEW v AS SELECT e.id FROM entity e WHERE NOT EXISTS (SELECT 1 FROM item i WHERE i.ent_id = e.id)
-- = Spj build=de894b0dd99afa83 refresh=46ed67fe5450890c chunk-units=03d3f310405e312e units=15a56efce5c2b0aa
CREATE VIEW v AS SELECT e.id FROM entity e WHERE e.id NOT IN (SELECT i.ent_id FROM item i)
-- = Spj build=cb855225af0f1ec0 refresh=fcfcda8dc7066f57 chunk-units=f66341fd54c55197 units=4fb22f7a1c2f7d83
CREATE VIEW v AS WITH t AS (SELECT e.id AS eid FROM entity e) SELECT t.eid FROM t WHERE t.eid NOT IN (SELECT i.ent_id FROM item i)
-- = Spj build=ddde2c659cead5d4 refresh=b9ed01cb75262498 chunk-units=3434551f6a7b2a6c units=575256252e5196cb
CREATE VIEW v AS SELECT x.eid FROM (SELECT e.id AS eid FROM entity e) x WHERE x.eid NOT IN (SELECT i.ent_id FROM item i)
-- = Spj build=ddde2c659cead5d4 refresh=b9ed01cb75262498 chunk-units=3434551f6a7b2a6c units=575256252e5196cb
CREATE TABLE item_n (id INT PRIMARY KEY, ent_id INT, v INT, FOREIGN KEY (ent_id) REFERENCES entity (id) ON DELETE SET NULL)
CREATE VIEW v AS SELECT e.id FROM entity e WHERE e.id NOT IN (SELECT i.ent_id FROM item_n i)
-- = Full("IN subquery over `item_n`: the units a cascade from `entity` changes are not known") full=fa061d36ebcefa6e
CREATE VIEW v AS SELECT p.a, p.b FROM pair p WHERE EXISTS (SELECT 1 FROM pair_item q WHERE q.pa = p.a)
-- = Full("EXISTS subquery over `pair_item`: the units a cascade from `pair` changes are not known") full=19d92b0850f52add
CREATE VIEW v AS SELECT e.id + 0 AS k, COUNT(*) AS n FROM entity e WHERE EXISTS (SELECT 1 FROM item i WHERE i.ent_id = e.id) GROUP BY e.id + 0
-- = Full("EXISTS subquery over `item`: the units a cascade from `entity` changes are not known") full=54c9a93a98aa4976
CREATE TABLE item_part (id INT PRIMARY KEY, item_id INT NOT NULL, v INT, FOREIGN KEY (item_id) REFERENCES item (id) ON DELETE CASCADE)
CREATE VIEW v AS SELECT e.id FROM entity e WHERE EXISTS (SELECT 1 FROM item i JOIN item_part q ON q.item_id = i.id WHERE i.ent_id = e.id)
-- = Full("EXISTS subquery over `item_part`: the units a cascade from `item` changes are not known") full=c4d9aed5b99a0a90
CREATE TABLE item_part_sub (id INT PRIMARY KEY, part_id INT NOT NULL, v INT, FOREIGN KEY (part_id) REFERENCES item_part (id) ON DELETE CASCADE)
CREATE VIEW v AS SELECT e.id FROM entity e WHERE EXISTS (SELECT 1 FROM item i JOIN item_part q ON q.item_id = i.id JOIN item_part_sub r ON r.part_id = q.id WHERE i.ent_id = e.id)
-- = Full("EXISTS subquery over `item_part`: the units a cascade from `item` changes are not known") full=80b057476665b694
CREATE VIEW v AS SELECT i.id FROM item i WHERE EXISTS (SELECT 1 FROM item_part q WHERE q.item_id = i.id)
-- = Full("EXISTS subquery over `item_part`: the units a cascade from `entity` changes are not known") full=b5559e95c80ce7cc
CREATE VIEW v AS SELECT l.id FROM link l JOIN entity e ON e.id = l.ent_id AND e.id NOT IN (SELECT a.ent_id FROM attr a WHERE a.v > 5)
-- = Full("subquery") full=689353f8641b6f62
CREATE VIEW v AS SELECT e.id FROM entity e JOIN link l ON l.ent_id = e.id AND EXISTS (SELECT 1 FROM item i WHERE i.ent_id = e.id)
-- = Full("subquery") full=d93295374a77ccfc
CREATE VIEW v AS SELECT e.id FROM link l JOIN entity e ON l.ent_id = e.id WHERE EXISTS (SELECT 1 FROM item i WHERE i.ent_id = e.id)
-- = Full("internal analyzer error: cannot resolve column l.ent_id") full=900290674f31c168
CREATE VIEW v AS SELECT e.id FROM link l, entity e WHERE l.ent_id = e.id AND EXISTS (SELECT 1 FROM item i WHERE i.ent_id = e.id)
-- = Full("internal analyzer error: cannot resolve column l.ent_id") full=693c7dd248adeb7a
CREATE VIEW v AS SELECT l.id FROM link l LEFT JOIN (SELECT e.id AS eid FROM entity e) x ON x.eid = l.ent_id WHERE x.eid NOT IN (SELECT a.ent_id FROM attr a WHERE a.v > 5)
-- = Full("internal analyzer error: cannot resolve column l.id") full=a3cb820bcb39620f
CREATE VIEW v AS SELECT e.id, e.v, a.v AS av FROM entity e LEFT JOIN attr a ON a.id = e.id WHERE EXISTS (SELECT 1 FROM item i WHERE i.ent_id = e.id)
-- = Spj build=86c4c8a03109fd64 refresh=015812cdd0d6898a chunk-units=0efc76d9e2db4314 units=a114df5160c32284
CREATE VIEW v AS SELECT e.id, e.v, a.v AS av FROM entity e JOIN attr a ON e.id IN (a.id) WHERE NOT EXISTS (SELECT 1 FROM item i WHERE i.ent_id = e.id)
-- = Spj build=a83ad52d8462eb23 refresh=26fd0f2e6bd97b9b chunk-units=520bf67f87132317 units=8b337315cee81f38
CREATE VIEW v AS WITH x AS (SELECT id, v FROM entity) SELECT x.id, x.v, a.v AS av FROM x JOIN attr a ON a.id = x.id
-- = Spj build=8f0040cef40e8f31 refresh=91b7700cd3249a56 chunk-units=5b5473784faec374 units=27321064ebac715b
CREATE VIEW v AS SELECT t.id, t.v, a.v AS av FROM (SELECT id, v FROM entity) t LEFT JOIN attr a ON a.id IN (t.id)
-- = Spj build=e005fa4343435c78 refresh=1b7c59e5f984c503 chunk-units=dc79a3066bb8d2f8 units=4b4727e67ef4ad26
-- src/analyzer/tests/cte_inlining.rs
CREATE VIEW v AS SELECT id, customer_id FROM orders WHERE total > 1
-- = Spj build=9f6181074dac809f refresh=17e8fa31a0fc660b chunk-units=90d0aad845422568 units=e13c816321437ac9
CREATE VIEW v AS SELECT o0.id FROM orders o0
-- = Spj build=fb0291aa77da0051 refresh=bc2585d92d624637 chunk-units=d12f323b026cec52 units=db55aeba4eb4573a
CREATE VIEW v AS SELECT d0.id FROM (SELECT id FROM orders) d0
-- = Spj build=e26ca263c7fb0670 refresh=5f49df227444863d chunk-units=5e5b1f31adcdb1b4 units=5d047f2fb383d89f
CREATE VIEW v AS WITH big AS (SELECT id, total, status FROM orders WHERE total > 5) SELECT id, status FROM big
-- = Spj build=b9514ba3ada5ff54 refresh=7d932ddd6342997c chunk-units=35b4fbb88f32ce93 units=da889ecf0988821e
CREATE VIEW v AS SELECT id, status FROM orders WHERE total > 5
-- = Spj build=2c693e973f968019 refresh=4feb13a1b1040f6d chunk-units=4383e7d4156cc902 units=53e3b498e5b39fa4
CREATE VIEW v AS WITH c AS (SELECT id, name FROM customers WHERE region_id = 3) SELECT o.id, c.name FROM orders o JOIN c ON c.id = o.customer_id
-- = Spj build=087c00679c98e303 refresh=8f765121459e0b9d chunk-units=166a606a9e9a914c units=13e4a91feebe07e0 keys=8a2e5b45a6c1efe3 presence=85b3efb7cb1d49e5 hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3
-- = Spj build=3a301dc253625449 refresh=ba6be81ba4007d96 chunk-units=0060cdbca05e87d2 units=6a75e7c2d4ca4e8e keys=fa6e0e19c0ba75cd presence=8a1941d977fa4b2d hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT x.id, x.name FROM (SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id) x
-- = Spj build=f65676941b5fc370 refresh=088c1a15198084e1 chunk-units=0928c22de667a76a units=22c98cab22b38ef9 keys=a6dccca7aaa63e02 hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS WITH a AS (SELECT id, customer_id FROM orders), b AS (SELECT a.id, c.name, c.region_id FROM a JOIN customers c ON c.id = a.customer_id) SELECT b.id, b.name, r.name AS region FROM b LEFT JOIN regions r ON r.id = b.region_id
-- = Spj build=b838fda647737cc8 refresh=6613ec41e1596a17 chunk-units=bbf22a0fe765f80a units=658223391a106e3c keys=4e6c6accbba0c882 hop=9276ba8e2aa3e049
CREATE VIEW v AS WITH t (k, n) AS (SELECT order_id, qty FROM order_items) SELECT o.id, t.n FROM orders o JOIN t ON t.k = o.id
-- = Spj build=56a47549efccd734 refresh=74251e70fac276e9 chunk-units=1ce4b489ad4861a1 units=bb35fa867803b77d
CREATE VIEW v AS SELECT o.id, d.name FROM orders o LEFT JOIN (SELECT id, name FROM customers WHERE region_id = 1) d ON d.id = o.customer_id
-- = Spj build=95dcc5ef205ad536 refresh=538e536ff0ada123 chunk-units=8ee998fc1b1770f3 units=92220166ac25a518 keys=8a1698621d8f97af presence=600e3a1f0497a9af hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT o.id, c.name FROM orders o LEFT JOIN customers c ON c.id = o.customer_id AND c.region_id = 1
-- = Spj build=8bd275515e709223 refresh=c760d42da101c510 chunk-units=76489afb3fe66e17 units=0e14b1dee2ac1941 keys=4d9a88b26f1c3a0a presence=a0dff8a6a7aca50f hop=50b16e32ae35cfbb
CREATE VIEW v AS WITH t AS (SELECT customer_id, COUNT(*) AS n, SUM(total) AS s FROM orders GROUP BY customer_id) SELECT customer_id, s FROM t WHERE customer_id > 3 AND n > 1
-- = Grouped build=ea69b1970aa939a3 refresh=1f00a3d47ea08c5f chunk-units=719303d459a356f3 units=5e6e6a1a9545a926
CREATE VIEW v AS SELECT customer_id, SUM(total) AS s FROM orders WHERE customer_id > 3 GROUP BY customer_id HAVING COUNT(*) > 1
-- = Grouped build=72510c5b8004bc26 refresh=9488821f5cfdad47 chunk-units=50525e9bf96e0da3 units=98b65476d15dade1
CREATE VIEW v AS WITH t AS (SELECT * FROM order_items ORDER BY qty) SELECT order_id, line FROM t
-- = Spj build=7c85f0136969b7f1 refresh=355abef07f1d8107 chunk-units=c7271fe5fae006df units=4ef1c187db47123e seed=193aa1aa88bf12ab
CREATE VIEW v AS SELECT order_id, line FROM order_items
-- = Spj build=0193fc89536662f3 refresh=a5d0c3e020582da9 chunk-units=1faf978b30470d2f units=4b9743fc350f12d3 seed=193aa1aa88bf12ab
CREATE VIEW v AS SELECT id FROM orders WHERE customer_id IN (WITH vip AS (SELECT id FROM customers WHERE region_id = 1) SELECT id FROM vip)
-- = Spj build=3b9d4c4d60863683 refresh=c164c8d6fe1968c7 chunk-units=2aea9c4fe24571b6 units=aa353bae3b3a5968 keys=22e211209dc6e619 presence=79d5fdde5f2227eb hop=d483ac866d8d4d49
CREATE VIEW v AS SELECT o.id FROM orders o JOIN customers c ON c.id = o.customer_id WHERE c.region_id = 1
-- = Spj build=706d1654f3b5afa0 refresh=1d9e51a80610e16b chunk-units=88a0b5b1f09f5152 units=6c1133ddffb30f54 keys=1ff4daf55c379381 presence=8b0b31ac6dd4cf7d hop=50b16e32ae35cfbb
-- src/analyzer/tests/differential.rs
CREATE VIEW v AS WITH t AS (SELECT id, status FROM orders WHERE total > 1) SELECT id FROM t
-- = Spj build=724f8b8b8ad7971f refresh=164c136a38645ee2 chunk-units=ae7eddb361c288c9 units=a5b9e612cc0edd0c
CREATE VIEW v AS WITH t AS (SELECT id, customer_id FROM orders WHERE status = 'paid') SELECT a.id, b.id AS other, c.id AS third FROM t a JOIN t b ON a.customer_id = b.customer_id JOIN t c ON c.customer_id = b.customer_id
-- = Spj build=2e9cf0a1aca6cbda refresh=94ac244cd0a222c7 chunk-units=f6914cce64db9ec6 units=384927c968bf22b0 keys=f2be479267b18dbf hop=84480f9e6c5fcac5
CREATE VIEW v AS WITH t (a, b) AS (SELECT id, total * 2 FROM orders) SELECT * FROM t
-- = Spj build=01c12aa4066dbd2d refresh=2f91354f5f472b97 chunk-units=5e5b1f31adcdb1b4 units=5d047f2fb383d89f
CREATE VIEW v AS SELECT d.id FROM (WITH x AS (SELECT id, total FROM orders) SELECT id FROM x WHERE total > 0) d
-- = Spj build=728cd2fb4bc1646c refresh=e44d8053394ebcaf chunk-units=2da95325d70872b1 units=e3c219b8b23038d2
CREATE VIEW v AS WITH orders AS (SELECT id, status FROM orders WHERE status = 'paid') SELECT id FROM orders
-- = Spj build=30c698df7fe9781e refresh=50a29ccb9bc5918a chunk-units=26a1c1da57cc2689 units=911594d5e37a04b5
CREATE VIEW v AS SELECT o.id, d.one, d.name FROM orders o LEFT JOIN (SELECT id, 1 AS one, name FROM customers) d ON d.id = o.customer_id
-- = Spj build=b3b8496c43922197 refresh=a2d5a5efc4303390 chunk-units=203d2acedf21feb1 units=50c79b8fcc3e2a00 keys=eec43b2099664203 hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT o.id, d.name FROM orders o LEFT JOIN (SELECT c.id, r.name FROM customers c JOIN regions r ON r.id = c.region_id) d ON d.id = o.customer_id
-- = Full("derived table `d` joins several tables on the NULL side of a LEFT JOIN") full=6e5df2b8b0b74685
CREATE VIEW v AS WITH t AS (SELECT customer_id, SUM(total) s FROM orders GROUP BY customer_id) SELECT customer_id, s * 2 AS d FROM t WHERE s > 10
-- = Grouped build=28b7da4fdc45ce77 refresh=3279ea9fb184a996 chunk-units=5dba38f64f9c32eb units=82ead88973cb6af3
CREATE VIEW v AS WITH t AS (SELECT DISTINCT customer_id FROM orders) SELECT customer_id FROM t
-- = Grouped build=0f37d9f4bbfbd95b refresh=3df4bb9bdb212142 chunk-units=60258d526e795536 units=00915629f8d1e37c
CREATE VIEW v AS SELECT n FROM (SELECT COUNT(*) AS n FROM orders) d WHERE n > 0
-- = Global build=b6a27790b6f0cdc4
CREATE VIEW v AS WITH t AS (SELECT customer_id, SUM(total) s FROM orders GROUP BY customer_id) SELECT c.name, t.s FROM customers c JOIN t ON t.customer_id = c.id
-- = Grouped build=c51f144253a5a83a refresh=3ed32f7beaab0845 chunk-units=cacb610d1bb62000 units=e6c00f566a47bcb7 seed=6543314fe8388aec
CREATE VIEW v AS WITH t AS (SELECT DISTINCT customer_id FROM orders) SELECT c.name FROM customers c JOIN t ON t.customer_id = c.id
-- = Grouped build=2611eb1e03e449fb refresh=094169f270e2af5a chunk-units=ca2c05a4a33cbe59 units=66de82a90efccab4 seed=6543314fe8388aec
CREATE VIEW v AS WITH t AS (SELECT customer_id, SUM(total) s FROM orders GROUP BY customer_id) SELECT c.name, t.s FROM customers c JOIN t ON t.customer_id = c.region_id
-- = Full("GROUP BY in CTE `t` joined to other tables") full=ad2a80750bed4c67
CREATE VIEW v AS WITH t AS (SELECT DISTINCT customer_id FROM orders) SELECT c.name FROM customers c JOIN t ON t.customer_id = c.region_id
-- = Full("DISTINCT in CTE `t` joined to other tables") full=76a659d2de88a650
CREATE VIEW v AS WITH t AS (SELECT customer_id, COUNT(*) n FROM orders GROUP BY customer_id) SELECT n, COUNT(*) FROM t GROUP BY n
-- = Full("GROUP BY in CTE `t` under an aggregate, DISTINCT, window or LIMIT") full=9a8eb5f36ea2ba1c
CREATE VIEW v AS WITH u AS (SELECT id FROM orders UNION ALL SELECT id FROM customers) SELECT id FROM u
-- = Full("UNION ALL in CTE `u` (needs branch plans)") full=af340fbac46e0f94
CREATE VIEW v AS SELECT x.id FROM (SELECT id FROM orders UNION SELECT id FROM customers) x
-- = Full("UNION in derived table `x`") full=0eba47898d3699de
CREATE VIEW v AS WITH t AS (SELECT id FROM orders ORDER BY total DESC LIMIT 5) SELECT id FROM t
-- = Full("ORDER BY … LIMIT in CTE `t`") full=90576fe37bfaddc7
CREATE VIEW v AS WITH t AS (SELECT id FROM orders LIMIT 5) SELECT id FROM t
-- = Full("LIMIT without ORDER BY in CTE `t`") full=d27a1696edd1d829
CREATE VIEW v AS WITH t AS (SELECT id, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY id) rn FROM orders) SELECT id FROM t WHERE rn = 1
-- = Full("window function in CTE `t`") full=1091626647bbe3d6
CREATE VIEW v AS WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT o.id FROM orders o JOIN r ON r.n = o.id
-- = Full("recursive CTE `r`") full=656941f08f81139e
CREATE VIEW v AS WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT id FROM orders
-- = Spj build=9df82ebdcac199a5 refresh=b3687fdcbeed2db5 chunk-units=903bb4fe2aa98ddc units=7ad9676d729b58a0
CREATE VIEW v AS WITH k AS (SELECT 1 AS one) SELECT o.id FROM orders o JOIN k ON k.one = o.id
-- = Full("no FROM clause in CTE `k`") full=9035fd4dbca0fcd3
CREATE VIEW v AS WITH t AS (SELECT id, NOW() AS ts FROM orders) SELECT id, ts FROM t
-- = Full("non-deterministic function NOW") full=bfb03f17a7373422
CREATE VIEW v AS SELECT id FROM orders WHERE customer_id IN (SELECT id FROM customers WHERE region_id = 2)
-- = Spj build=d81ca8ab99b03c03 refresh=2c52ea2e69b3474f chunk-units=c555db635bce3579 units=24b4e0780e1b538b keys=a0bd303f6f4a6399 presence=d2b2348777d576fa hop=d483ac866d8d4d49
CREATE VIEW v AS SELECT o.id FROM orders o WHERE EXISTS (SELECT 1 FROM order_items i WHERE i.order_id = o.id AND i.qty > 5)
-- = Spj build=11df6a539c4b816d refresh=33f69cf8fa5e949c chunk-units=3f9df71a6f6e4053 units=5014f736a5399507
CREATE VIEW v AS SELECT o.id FROM orders o WHERE NOT EXISTS (SELECT 1 FROM order_items i WHERE i.order_id = o.id)
-- = Spj build=ef02362ee8b93d31 refresh=ca2c3d5158808ad5 chunk-units=cff2a8dc7b754206 units=306404a34ae6041d
CREATE VIEW v AS SELECT c.id, c.name FROM customers c WHERE c.id IN (SELECT customer_id FROM orders WHERE status = 'paid')
-- = Spj build=fc6f0bc2991446da refresh=238d68efd8abac47 chunk-units=d358574e8f1b9682 units=ce3cbed55b6825e3 seed=e37086300ee48df5
CREATE VIEW v AS SELECT customer_id, COUNT(*) FROM orders o WHERE EXISTS (SELECT 1 FROM customers c WHERE c.id = o.customer_id AND c.region_id = 1) GROUP BY customer_id
-- = Grouped build=aefd41258e20a24e refresh=0f52695599c3b19f chunk-units=05b5300e2cabf4b0 units=cd758de86dbde23b presence=7ea55096483039fa
CREATE VIEW v AS SELECT o.id FROM orders o WHERE o.customer_id IN (SELECT customer_id FROM orders WHERE total > 100)
-- = Spj build=8a289f5dfe05e097 refresh=8bf9563ea0576f8a chunk-units=a650e1615b34941a units=7a9362933e2f16d1 lookup=afa3cdef5c114a9c
CREATE VIEW v AS SELECT id FROM orders WHERE customer_id NOT IN (SELECT id FROM customers)
-- = Full("IN subquery over `customers`: the units a cascade from `regions` changes are not known") full=0f7f16860dc4e03a
CREATE VIEW v AS SELECT COUNT(*) FROM orders o WHERE EXISTS (SELECT 1 FROM order_items i WHERE i.order_id = o.id)
-- = Full("EXISTS subquery over `order_items`: the units a cascade from `orders` changes are not known") full=2e3b9bf835d06618
CREATE VIEW v AS WITH vip AS (SELECT id FROM customers WHERE region_id = 1) SELECT id FROM orders WHERE customer_id IN (SELECT id FROM vip)
-- = Spj build=3b9d4c4d60863683 refresh=c164c8d6fe1968c7 chunk-units=2aea9c4fe24571b6 units=aa353bae3b3a5968 keys=22e211209dc6e619 presence=79d5fdde5f2227eb hop=d483ac866d8d4d49
CREATE VIEW v AS SELECT DISTINCT 1 FROM orders
-- = Global build=2e6ff0417b7b697b
CREATE VIEW v AS SELECT DISTINCT customer_id, COUNT(*) FROM orders GROUP BY customer_id
-- = Grouped build=69fbab5e8f10d865 refresh=526b76926cf1103d chunk-units=aea4370b60f437ca units=29117e0ccfb61523
CREATE VIEW v AS SELECT ALL id FROM orders
-- = Spj build=9df82ebdcac199a5 refresh=b3687fdcbeed2db5 chunk-units=903bb4fe2aa98ddc units=7ad9676d729b58a0
CREATE VIEW v AS WITH t AS (SELECT id, total FROM orders) SELECT id, total /* c */ + 1 FROM t
-- = Full("unaliased column `total /* c */ + 1` needs an alias (its server-generated name differs between versions)") full=565f0bd13fc60309
CREATE VIEW v AS SELECT `o`.id AS `id`, `o`.status AS `status`, SUM(`order_items`.qty * `order_items`.price) AS `amount` FROM orders o JOIN order_items ON (`order_items`.order_id = `o`.id) WHERE (`o`.status <> 'x') GROUP BY `order_items`.order_id, `o`.`id`, `o`.`status` HAVING (COUNT(*) > 1)
-- = Grouped build=082c312c988eae90 refresh=633774af51edadb4 chunk-units=823057e24ee87701 units=2d745611e5a87ca9
CREATE VIEW v AS SELECT o.id, o.status, SUM(i.qty * i.price) AS amount FROM orders o JOIN order_items i ON i.order_id = o.id WHERE o.status <> 'x' GROUP BY i.order_id, o.id, o.status HAVING COUNT(*) > 1
-- = Grouped build=977a76c43b65d8c6 refresh=23af4d9acdea5435 chunk-units=35eadd874e666361 units=9c166cc197308581
CREATE VIEW v AS WITH t AS (SELECT customer_id, SUM(total) AS s FROM orders GROUP BY customer_id) SELECT c.id, t.s FROM customers c JOIN t ON t.customer_id = c.region_id
-- = Full("GROUP BY in CTE `t` joined to other tables") full=4b73db856422172d
CREATE VIEW v AS WITH t AS (SELECT status, COUNT(*) AS n FROM orders GROUP BY status) SELECT c.id, t.n FROM customers c JOIN t ON t.status = c.id
-- = Full("GROUP BY in CTE `t` joined to other tables") full=fd3fc4d104e34df0
-- src/analyzer/tests/expr_keys.rs
CREATE VIEW v AS SELECT price FROM t
-- = Spj build=e92c6f0a3e47e869 refresh=dcc4db8a947975ee chunk-units=80f193f0f4679705 units=8f7cc178571a366f
CREATE VIEW v AS SELECT PRICE FROM t
-- = Spj build=521fe61ef668b22b refresh=a3c7386ed6b5892e chunk-units=80f193f0f4679705 units=8f7cc178571a366f
CREATE VIEW v AS SELECT `Price` FROM t
-- = Spj build=82ddc7a88057ee95 refresh=425065ac8b7a5cc3 chunk-units=80f193f0f4679705 units=8f7cc178571a366f
CREATE VIEW v AS SELECT t.price FROM t
-- = Spj build=58cc161587769c80 refresh=f8543c200159e97f chunk-units=80f193f0f4679705 units=8f7cc178571a366f
CREATE VIEW v AS SELECT t.PRICE FROM t
-- = Spj build=09afee09e318246f refresh=564933e4ff009510 chunk-units=80f193f0f4679705 units=8f7cc178571a366f
CREATE VIEW v AS SELECT 'A' FROM t
-- = Spj build=d5eae942307eadf8 refresh=e68ac69db3c568bb chunk-units=80f193f0f4679705 units=8f7cc178571a366f
CREATE VIEW v AS SELECT 'a' FROM t
-- = Spj build=ee9145bbaf5fbb03 refresh=2281e22a7481cbd5 chunk-units=80f193f0f4679705 units=8f7cc178571a366f
CREATE VIEW v AS WITH t AS (SELECT customer_id, SUM(total) s, COUNT(*) n FROM orders GROUP BY customer_id) SELECT CUSTOMER_ID, s FROM t WHERE customer_id > 3 AND n > 1
-- = Grouped build=907b82ab38bfb990 refresh=5c9a1afdf25ccfe2 chunk-units=105fa0205d9d88a7 units=e3dfaf78620c3db1
CREATE VIEW v AS WITH t AS (SELECT customer_id, SUM(total) s, COUNT(*) n FROM orders GROUP BY customer_id) SELECT customer_id, s FROM t WHERE customer_id > 3 AND n > 1
-- = Grouped build=ea69b1970aa939a3 refresh=1f00a3d47ea08c5f chunk-units=719303d459a356f3 units=5e6e6a1a9545a926
CREATE VIEW v AS WITH t AS (SELECT customer_id, SUM(total) s FROM orders GROUP BY customer_id) SELECT c.name, t.s FROM customers c JOIN t ON t.CUSTOMER_ID = c.id
-- = Grouped build=c51f144253a5a83a refresh=3ed32f7beaab0845 chunk-units=cacb610d1bb62000 units=e6c00f566a47bcb7 seed=6543314fe8388aec
CREATE VIEW v AS SELECT DISTINCT customer_id, COUNT(*) FROM orders GROUP BY CUSTOMER_ID
-- = Grouped build=fd38b4a22407cc2c refresh=cd96610979067f1c chunk-units=9604ff0ec3349d38 units=5f757058a645fea6
CREATE VIEW v AS SELECT customer_id, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY id) AS rn, SUM(total) OVER w AS run FROM orders WINDOW w AS (PARTITION BY CUSTOMER_ID ORDER BY id)
-- = Grouped build=84c1c1b101f06aee refresh=847e2197b17cfd16 chunk-units=89c84453945d549f units=22d8dfdcb94800d6
CREATE VIEW v AS SELECT customer_id, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY id) AS rn, SUM(total) OVER w AS run FROM orders WINDOW w AS (PARTITION BY customer_id ORDER BY id)
-- = Grouped build=eea21cd75ed46df9 refresh=33d46f3b26e1ffe0 chunk-units=89c84453945d549f units=22d8dfdcb94800d6
-- src/analyzer/tests/group_scope.rs
CREATE VIEW v AS SELECT status AS g, COUNT(*) AS n FROM orders GROUP BY g
-- = Grouped build=43a82db7102c93ab refresh=3c654b5a83b5285a chunk-units=5e2f104453a577a6 units=2f5c2f5296b36300
CREATE VIEW v AS SELECT status AS g, customer_id AS c, COUNT(*) AS n FROM orders GROUP BY g, c
-- = Grouped build=305b8d2304608425 refresh=329852291bc3883e chunk-units=e338d6b9b7096ff7 units=99782c92673a9c2a
CREATE VIEW v AS SELECT status AS g, COUNT(*) AS n FROM orders GROUP BY g HAVING COUNT(*) > 1
-- = Grouped build=1d17be3a41723264 refresh=3eb865f5702a09ee chunk-units=2887df9575a37062 units=8c60e515be3538c1
CREATE VIEW v AS SELECT customer_id * 2 AS twice, COUNT(*) AS n FROM orders GROUP BY twice
-- = Grouped build=d10fb201c98bf423 refresh=c192adcdeac4f0b9 chunk-units=7e8f235ae9ceac20 units=48d42ba46de6c25d lookup=90fbbfbcfe040246
CREATE VIEW v AS SELECT status AS note, COUNT(*) AS n FROM orders GROUP BY note
-- = Grouped build=c7db9effef006ac7 refresh=62d840f721558f7b chunk-units=e37af4d30ea6f846 units=a85ed9edbf3f6cdb
CREATE VIEW v AS SELECT status AS g, customer_id, COUNT(*) AS n FROM orders GROUP BY status HAVING status <> 'x'
-- = Grouped build=6a8b97c82a3dc806 refresh=e54f03884e1b4a6b chunk-units=ae6dbd602c7d873e units=0cd95c853b627077
CREATE VIEW v AS SELECT d.id, d.note, c.name FROM (SELECT id, note, MAX(total) AS m FROM orders GROUP BY id) d JOIN customers c ON c.id = d.id
-- = Full("GROUP BY in derived table `d` joined to other tables") full=3bd0c06bea13cb7f
CREATE VIEW v AS SELECT o.id, o.note FROM (SELECT id, note, MAX(total) AS m FROM orders GROUP BY id) o
-- = Grouped build=d59f7acc34405992 refresh=175992a941a6ace7 chunk-units=296e04a0903d2fd0 units=6a526543230011da
CREATE VIEW v AS SELECT d.order_id, d.line, d.qty, c.name FROM (SELECT order_id, line, qty, MAX(price) AS m FROM order_items GROUP BY order_id, line) d JOIN customers c ON c.id = d.order_id
-- = Full("GROUP BY in derived table `d` joined to other tables") full=552db4497c79f820
CREATE VIEW v AS SELECT d.order_id, d.qty, c.name FROM (SELECT order_id, qty, MAX(price) AS m FROM order_items GROUP BY order_id) d JOIN customers c ON c.id = d.order_id
-- = Full("GROUP BY in derived table `d` joined to other tables") full=6081816236c2bf72
CREATE VIEW v AS SELECT x.n FROM orders o JOIN LATERAL (SELECT COUNT(*) AS n FROM order_items i WHERE i.order_id = o.id) x ON true
-- = Full("LATERAL derived table `x`") full=1a144d85a42ad357
CREATE VIEW v AS SELECT d.id, d.qty, c.name FROM (SELECT o.id, i.qty, MAX(o.total) AS m FROM orders o JOIN order_items i ON i.order_id = o.id GROUP BY o.id) d JOIN customers c ON c.id = d.id
-- = Full("GROUP BY in derived table `d` joined to other tables") full=2ec382ce291b4c90
CREATE VIEW v AS SELECT d.id, d.note, c.name FROM (SELECT o.id, o.note, MAX(o.total) AS m FROM orders o JOIN order_items i ON i.order_id = o.id GROUP BY o.id) d JOIN customers c ON c.id = d.id
-- = Full("GROUP BY in derived table `d` joined to other tables") full=658118bb67b8112f
CREATE VIEW v AS SELECT x.status AS g, COUNT(*) AS n FROM (SELECT id, status FROM orders) x GROUP BY g HAVING g <> 'new'
-- = Grouped build=e8f46005f9bd362b refresh=99cd1b3dd5b29d7e chunk-units=8a2812fc21321b5b units=855379b6fd5eb377
CREATE VIEW v AS SELECT x.status AS g, COUNT(*) AS n FROM (SELECT id, status FROM orders) x GROUP BY g HAVING x.status <> 'new'
-- = Grouped build=e8f46005f9bd362b refresh=99cd1b3dd5b29d7e chunk-units=8a2812fc21321b5b units=855379b6fd5eb377
-- src/analyzer/tests/internal_views.rs
CREATE VIEW v AS WITH t AS (SELECT customer_id, SUM(total) AS s FROM orders GROUP BY customer_id) SELECT r.id, t.s FROM regions r JOIN t ON t.customer_id = r.id + 1
-- = Full("GROUP BY in CTE `t` joined to other tables") full=2bb0b5eeead6d883
CREATE VIEW v AS SELECT o.id, o.status FROM orders o WHERE EXISTS (SELECT 1 FROM order_items i WHERE i.order_id = o.id AND i.qty > 5)
-- = Spj build=df2c919f18699adb refresh=129b0c1b70062ac9 chunk-units=3f9df71a6f6e4053 units=5014f736a5399507
CREATE VIEW v AS SELECT o.id, o.status FROM orders o WHERE o.customer_id IN (SELECT qty FROM order_items WHERE price > 1)
-- = Full("IN subquery over `order_items`: the units a cascade from `orders` changes are not known") full=10d40ffe186b6845
CREATE VIEW v AS SELECT o.id FROM orders o WHERE o.status <> 'x' AND o.customer_id IN (SELECT customer_id FROM orders WHERE total > 100)
-- = Spj build=ed8a1854bf931332 refresh=300c07b7d0511f06 chunk-units=d539c3ffe8cf50b3 units=65c1867c378291fd lookup=02ae62b89596235e
CREATE VIEW v AS SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id WHERE NOT EXISTS (SELECT 1 FROM regions r WHERE r.id = c.region_id)
-- = Spj build=a1831b8eeaab288a refresh=e603e42ad97b12b7 chunk-units=0f28a00b6c4c1c0e units=575c69de55762f08 keys=098d3923d17905e9 lookup=8a2abf48d6f3fca6 hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT id FROM orders WHERE EXISTS (SELECT 1 FROM regions WHERE name = 'x')
-- = Spj build=2746274d2159509c refresh=4d117161f7fbdd8f chunk-units=ed4771685e725d15 units=247b4d0fa171c242 lookup=6b0861468b014394
CREATE VIEW v AS SELECT c.id, c.name FROM customers c WHERE c.id IN (SELECT o.customer_id FROM orders o JOIN order_items i ON i.order_id = o.id WHERE i.qty > 4)
-- = Full("IN subquery over `order_items`: the units a cascade from `orders` changes are not known") full=81e708d643b9e9c2
CREATE VIEW v AS SELECT c.region_id, COUNT(*) AS n FROM customers c WHERE EXISTS (SELECT 1 FROM orders o, order_items i WHERE i.order_id = o.id AND o.customer_id = c.id AND i.qty > 4) GROUP BY c.region_id
-- = Full("EXISTS subquery over `order_items`: the units a cascade from `orders` changes are not known") full=ff97876fe723ffc4
CREATE VIEW v AS SELECT c.id FROM customers c WHERE NOT EXISTS (SELECT 1 FROM orders o JOIN order_items i ON i.order_id = o.id WHERE o.customer_id = c.id)
-- = Full("NOT EXISTS subquery over `order_items`: the units a cascade from `orders` changes are not known") full=9ff8bcb06b5f4634
CREATE VIEW v AS SELECT c.id FROM customers c WHERE c.id NOT IN (SELECT o.customer_id FROM orders o JOIN order_items i ON i.order_id = o.id)
-- = Full("IN subquery over `order_items`: the units a cascade from `orders` changes are not known") full=0346d77a90d54324
CREATE VIEW v AS SELECT c.id FROM customers c WHERE c.region_id IN (SELECT r.id FROM regions r JOIN customers c2 USING (id, name))
-- = Full("IN subquery over `customers`: the units a cascade from `regions` changes are not known") full=1b4f6c0b6a31dab1
CREATE VIEW v AS SELECT c.id FROM customers c WHERE c.id IN (SELECT o.customer_id FROM orders o LEFT JOIN order_items i ON i.order_id = o.id WHERE i.qty IS NULL)
-- = Full("IN subquery with an outer join") full=728e7f3aaf8d6d50
CREATE VIEW v AS SELECT id FROM orders WHERE NOT EXISTS (SELECT 1 FROM order_items i WHERE i.order_id = orders.id LIMIT 1)
-- = Full("NOT EXISTS subquery with LIMIT") full=e05fd3a757bbabed
CREATE VIEW v AS SELECT c.id FROM customers c WHERE c.id IN (SELECT o.customer_id FROM orders o JOIN order_items i ON i.order_id = o.id GROUP BY o.customer_id HAVING SUM(i.qty) > 4)
-- = Full("IN subquery with an aggregate") full=85639aa6abe431f8
CREATE VIEW v AS SELECT c.id FROM customers c WHERE c.id IN (SELECT d.customer_id FROM (SELECT customer_id, COUNT(*) AS n FROM orders GROUP BY customer_id) d WHERE d.n > 2)
-- = Full("IN subquery with an aggregate") full=731544a610914e40
CREATE VIEW v AS SELECT c.id FROM customers c WHERE c.id IN (SELECT o.customer_id FROM orders o JOIN order_items i ON i.order_id = o.id)
-- = Full("IN subquery over `order_items`: the units a cascade from `orders` changes are not known") full=5a2b2cbac15692bc
CREATE VIEW v AS WITH t AS (SELECT id, customer_id, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY id) AS rn FROM orders) SELECT id, customer_id FROM t WHERE rn = 1
-- = Full("window function in CTE `t`") full=224b814d9dd3cd50
CREATE VIEW v AS WITH top AS (SELECT id, total AS amount FROM orders ORDER BY amount DESC, id LIMIT 5) SELECT c.name, t.amount FROM customers c JOIN top t ON t.id = c.id
-- = Full("ORDER BY … LIMIT in CTE `top`") full=9881e24e0c9b0f5c
CREATE VIEW v AS SELECT c.region_id, SUM(i.qty) AS units, COUNT(*) AS n FROM order_items i JOIN orders o ON o.id = i.order_id JOIN customers c ON c.id = o.customer_id GROUP BY c.region_id
-- = Grouped build=abfef64490490410 refresh=302487c0d1f1f6a9 chunk-units=c2eb73f757e81dd3 units=eb29cdf2fa8f6d84 lookup=14d1e3c53e49c720 combination=b5922f6d80b22c05 hop=c876f8757124a12b seed=193aa1aa88bf12ab
CREATE VIEW v AS SELECT c.region_id, COUNT(*) AS n FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE o.status <> 'x' AND c.name <> 'y' GROUP BY c.region_id
-- = Full("group key on the NULL side of a LEFT JOIN") full=5ebd5839ad53c1e8
CREATE VIEW v AS SELECT o.id, (SELECT name FROM customers c WHERE c.id = o.customer_id) AS cname FROM orders o
-- = Spj build=d74c2cfeffb80762 refresh=0aa992f1e323484c chunk-units=4340462e7d0812bd units=1dcab1a2df47c929 keys=7836952f1e4c7260 hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT o.id, (SELECT name FROM customers c WHERE c.id = o.customer_id) FROM orders o WHERE (SELECT region_id FROM customers c WHERE c.id = o.customer_id) = 3
-- = Spj build=ee458279133064f0 refresh=83783aa6ce6ff640 chunk-units=3c3c806422752ddf units=ba3b8db32fc2afb4 keys=d1c6eff0128898f6 hop=5a11fdd1dcd2fc8c seed=e37086300ee48df5
CREATE VIEW v AS SELECT o.id, (SELECT name FROM customers c WHERE c.region_id = o.customer_id) AS n FROM orders o
-- = Full("subquery") full=0c469005e71b686b
CREATE VIEW v AS SELECT o.id, (SELECT COUNT(*) FROM order_items i WHERE i.order_id = o.id) AS n FROM orders o
-- = Full("correlated aggregate subquery in the SELECT list") full=23b66c79b295e1ac
CREATE VIEW v AS SELECT o.id, c.name FROM customers c RIGHT JOIN orders o ON o.customer_id = c.id
-- = Spj build=e95da31d813b6f49 refresh=48f320c9711a3677 chunk-units=cf59c1adea03f697 units=bb76a769c839a747 keys=04adb6601c98cbeb hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT o.id, c.name FROM orders o STRAIGHT_JOIN customers c ON c.id = o.customer_id
-- = Spj build=b74a5a21ccd84d85 refresh=58a2aaa0f2c5f1c5 chunk-units=6b1ad5f432d1178d units=ed8c595b829baa02 keys=2dee7bc28612b26d hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT o.id, i.qty, c.name FROM (orders o JOIN order_items i ON i.order_id = o.id) JOIN customers c ON c.id = o.customer_id
-- = Spj build=4713f7a817f0ae5b refresh=accad3f40cb840cd chunk-units=544cba95e98fec91 units=f2c8c53bea877066 keys=d2277293001bf851 hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT r.id, r.name FROM regions r NATURAL JOIN customers c
-- = Spj build=ee3ec0e7a20ee48b refresh=bc4f3b28a0304376 chunk-units=cb073a31e488abcf units=a84f7016f5ac73a6 seed=6543314fe8388aec
CREATE VIEW v AS SELECT o.id FROM orders o JOIN (customers c LEFT JOIN regions r ON r.id = c.region_id) ON c.id = o.customer_id
-- = Full("parenthesized join (customers c LEFT JOIN regions r ON r.id = c.region_id) that cannot be flattened into the FROM chain") full=ec69fad064eaab5f
CREATE VIEW v AS WITH paid AS (SELECT id, customer_id FROM orders WHERE status = 'paid') SELECT id, customer_id AS who, 'o' AS src FROM paid UNION ALL SELECT o.id, c.id, 'c' FROM orders o JOIN customers c ON c.id = o.customer_id UNION ALL (SELECT customer_id, COUNT(*), 'g' FROM orders GROUP BY customer_id)
-- = Full("UNION ALL (needs branch plans)") full=bc167e945953efaa
-- src/analyzer/tests/json_units.rs
CREATE VIEW v AS SELECT grp, doc, COUNT(*) AS n FROM docs GROUP BY grp, doc
-- = Full("JSON value `doc` in a composite group key: MySQL compares JSON by representation in multi-row IN lists") full=f03756875d216057
CREATE VIEW v AS SELECT DISTINCT grp, doc FROM docs
-- = Full("JSON value `doc` in a composite group key: MySQL compares JSON by representation in multi-row IN lists") full=3f5f7307e281a9f0
CREATE VIEW v AS SELECT id, SUM(grp) OVER (PARTITION BY grp, doc) AS s FROM docs
-- = Full("JSON value `doc` in a composite group key: MySQL compares JSON by representation in multi-row IN lists") full=b4263772bcd074ac
CREATE VIEW v AS SELECT grp, CASE WHEN grp > 1 THEN doc END AS k, COUNT(*) AS n FROM docs GROUP BY grp, k
-- = Full("JSON value `CASE WHEN grp > 1 THEN doc END` in a composite group key: MySQL compares JSON by representation in multi-row IN lists") full=0a19b537db5e4f3c
CREATE VIEW v AS SELECT grp, IFNULL(JSON_OBJECT('k', id), JSON_OBJECT()) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k
-- = Full("JSON value `IFNULL(JSON_OBJECT('k', id), JSON_OBJECT())` in a composite group key: MySQL compares JSON by representation in multi-row IN lists") full=4117cf1295728a5f
CREATE VIEW v AS SELECT grp, CAST(JSON_UNQUOTE(doc) AS JSON) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k
-- = Full("group key `CAST(JSON_UNQUOTE(doc) AS JSON)` is a JSON value computed by a function (MariaDB compares it as JSON, its unit filter as text): group by the column, or by its text with ->> / JSON_UNQUOTE") full=52cb979943b2883a
CREATE VIEW v AS SELECT grp, CONVERT(JSON_UNQUOTE(doc), JSON) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k
-- = Full("group key `CONVERT(JSON_UNQUOTE(doc), JSON)` is a JSON value computed by a function (MariaDB compares it as JSON, its unit filter as text): group by the column, or by its text with ->> / JSON_UNQUOTE") full=f2892de629d63ccb
CREATE VIEW v AS SELECT CONVERT(JSON_UNQUOTE(doc), JSON) AS k, COUNT(*) AS n FROM docs GROUP BY k
-- = Full("group key `CONVERT(JSON_UNQUOTE(doc), JSON)` is a JSON value computed by a function (MariaDB compares it as JSON, its unit filter as text): group by the column, or by its text with ->> / JSON_UNQUOTE") full=e12e3f1fa6846d10
CREATE VIEW v AS SELECT doc, COUNT(*) AS n FROM docs GROUP BY doc
-- = Grouped build=097a000c6f69e64e refresh=ec82fc21274c6eea chunk-units=a8f6513d679e011c units=d247134392a47fc5 lookup=72395474e32e83b9
CREATE VIEW v AS SELECT DISTINCT doc FROM docs
-- = Grouped build=893a66c2388281fa refresh=2ee8c5790b11b8a7 chunk-units=314789897f927e82 units=0653728c92e11461 lookup=72395474e32e83b9
CREATE VIEW v AS SELECT grp, JSON_UNQUOTE(JSON_EXTRACT(doc, '$.a')) AS a, COUNT(*) AS n FROM docs GROUP BY grp, a
-- = Grouped build=257c2d38bd03f0cc refresh=c75fdda56057925d chunk-units=c4e712b9fa871fb9 partial=cf40d34059a52339 units=d45dbbf7f7b2a267
CREATE VIEW v AS SELECT grp, doc ->> '$.a' AS a, COUNT(*) AS n FROM docs GROUP BY grp, a
-- = Grouped build=7fce9bb4d6a1db1b refresh=b1570deefac51023 chunk-units=1296b26662debebe partial=81de3e4b76dba202 units=6e696332e15b23ab
CREATE VIEW v AS SELECT grp, LOWER(doc ->> '$.a') AS a, COUNT(*) AS n FROM docs GROUP BY grp, a
-- = Grouped build=126ee43eaf1191d8 refresh=b7bd75402237ba01 chunk-units=cea0bc14d8113cc9 partial=d1904ec83c2e5f27 units=89e40c30b5f27742
CREATE VIEW v AS SELECT grp, JSON_VALUE(doc, '$.a') AS a, COUNT(*) AS n FROM docs GROUP BY grp, a
-- = Grouped build=acf5a89b882d35cf refresh=8be667e7da2fe0c6 chunk-units=e8370dd435d2e1bb partial=0a1c0557b690fba2 units=1403b1ca3a01126d
CREATE VIEW v AS SELECT grp, JSON_LENGTH(doc) AS l, COUNT(*) AS n FROM docs GROUP BY grp, l
-- = Grouped build=2aec3f1f55e6fceb refresh=17fcfcb199ac39e1 chunk-units=b1f87505c77cf3c0 partial=ce3d33089b0a7145 units=4600e51337351c29
CREATE VIEW v AS SELECT grp, CAST(doc AS CHAR) AS t, COUNT(*) AS n FROM docs GROUP BY grp, t
-- = Grouped build=89fe3cad7ddd2fa6 refresh=5053df6fb4e08f3b chunk-units=410153629f45981c partial=c62593dfd046abc7 units=f2cf43006d3f50cc
CREATE TABLE docs_m (id INT PRIMARY KEY, grp INT, doc LONGTEXT)
CREATE VIEW v AS SELECT grp, doc, COUNT(*) AS n FROM docs_m GROUP BY grp, doc
-- = Grouped build=89aa9d91d5c0a635 refresh=a8f5783a5579d05c chunk-units=ceb82311637bde80 units=0e9e0ca4586f1f6f
CREATE VIEW v AS SELECT id, doc, COUNT(*) AS n FROM docs GROUP BY id, doc
-- = Grouped build=e76e3737474127f9 refresh=ae66592041eb6e25 chunk-units=bb376bc5301a6c33 units=a852a40783167414
CREATE VIEW v AS SELECT id AS k, doc, COUNT(*) AS n FROM docs GROUP BY k, doc
-- = Grouped build=e5828e41d5f3fde8 refresh=1f627d4e59cb9ad5 chunk-units=0e1847a1ba48bbe0 units=665f8540b1deff1c
CREATE VIEW v AS SELECT id, doc, COUNT(*) AS n FROM docs GROUP BY 1, 2
-- = Grouped build=f76646ae0d982d55 refresh=447568f11193de9f chunk-units=832d34b515687a34 units=f1d6ba51363925e1
CREATE VIEW v AS SELECT doc, COUNT(*) AS n FROM docs GROUP BY id, doc
-- = Grouped build=6849fea1190f15aa refresh=f0731d6d97bd1272 chunk-units=ba649d95f1b3575a units=0fa452ee225387d1
CREATE TABLE docs_ab (id INT PRIMARY KEY, a INT, b INT, grp INT, doc JSON)
CREATE VIEW v AS SELECT a, b, doc, COUNT(*) AS n FROM docs_ab GROUP BY a, b, doc
-- = Full("JSON value `doc` in a composite group key: MySQL compares JSON by representation in multi-row IN lists") full=915c14a28ce78696
CREATE VIEW v AS SELECT DISTINCT id, doc FROM docs
-- = Grouped build=a44bc351be9c467c refresh=52aeb8e62f74014c chunk-units=5316c749b3e04937 units=55d4d814dbd9f1cf
CREATE VIEW v AS SELECT a, doc, COUNT(*) AS n FROM docs_ab GROUP BY a, doc
-- = Full("JSON value `doc` in a composite group key: MySQL compares JSON by representation in multi-row IN lists") full=eaac758ac4522725
CREATE VIEW v AS SELECT id, SUM(grp) OVER (PARTITION BY id, doc) AS s FROM docs
-- = Grouped build=d0964f302a32a970 refresh=97eceb27666ce925 chunk-units=df2b157858a01262 units=e45ce7cfd1cb7c0d
CREATE VIEW v AS SELECT a, SUM(grp) OVER (PARTITION BY a, b, doc) AS s FROM docs_ab
-- = Full("JSON value `doc` in a composite group key: MySQL compares JSON by representation in multi-row IN lists") full=c47ebfb5d5ac9177
CREATE VIEW v AS SELECT a, SUM(grp) OVER (PARTITION BY a, doc) AS s FROM docs_ab
-- = Full("JSON value `doc` in a composite group key: MySQL compares JSON by representation in multi-row IN lists") full=ce03392ca432f207
CREATE VIEW v AS WITH x AS (SELECT grp AS g, doc AS j FROM docs) SELECT g, j, COUNT(*) AS n FROM x GROUP BY g, j
-- = Full("JSON value `docs.doc` in a composite group key: MySQL compares JSON by representation in multi-row IN lists") full=f3c4f90708434b17
CREATE VIEW v AS SELECT g, j, COUNT(*) AS n FROM (SELECT grp AS g, doc AS j FROM docs) x GROUP BY g, j
-- = Full("JSON value `docs.doc` in a composite group key: MySQL compares JSON by representation in multi-row IN lists") full=288b0d6a64262374
CREATE VIEW v AS WITH x AS (SELECT grp AS g, doc AS j FROM docs_m) SELECT g, j, COUNT(*) AS n FROM x GROUP BY g, j
-- = Grouped build=a39ff9ac8190859c refresh=39445e1805f1c33e chunk-units=ada94993dfaa99ec units=59ebf7e4e84150eb
CREATE VIEW v AS SELECT g, j, COUNT(*) AS n FROM (SELECT grp AS g, doc AS j FROM docs_m) x GROUP BY g, j
-- = Grouped build=a39ff9ac8190859c refresh=39445e1805f1c33e chunk-units=ada94993dfaa99ec units=59ebf7e4e84150eb
CREATE VIEW v AS WITH x AS (SELECT id AS k, doc AS j FROM docs) SELECT k, j, COUNT(*) AS n FROM x GROUP BY k, j
-- = Grouped build=766637c714a24578 refresh=7a9873ec9e6511c1 chunk-units=e04a950469a2e099 units=1a3b4504e91814a3
CREATE VIEW v AS select `o`.`id` AS `id`,`c`.`name` AS `name` from (`db`.`orders` `o` join `db`.`customers` `c` on((`c`.`id` = `o`.`customer_id`)))
-- = Spj build=9d49c77374f6cde4 refresh=3b60d2c70fd296ae chunk-units=d406ec627db48a96 units=c350d1bec9457131 keys=3794b31920e4cbae hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT * FROM regions
-- = Spj build=fd57a32b1b6599c5 refresh=67d15bce0c058d48 chunk-units=d07b6b95e96db158 units=bfb608ea0ad132d1
CREATE VIEW v AS select `db`.`regions`.`id` AS `id`,`db`.`regions`.`name` AS `name` from `db`.`regions`
-- = Spj build=853eb9ae464c1d37 refresh=ad2a4a08c67dc8d5 chunk-units=d42ab5b1c7fb555b units=7aa75e1711434e7e
CREATE VIEW v AS WITH t AS (SELECT id FROM orders WHERE total > 5) SELECT id FROM t
-- = Spj build=c2fa09edb44e9ecb refresh=255ea8ea0a8e693f chunk-units=35b4fbb88f32ce93 units=da889ecf0988821e
CREATE VIEW v AS with `t` as (select `db`.`orders`.`id` AS `id` from `db`.`orders` where (`db`.`orders`.`total` > 5)) select `t`.`id` AS `id` from `t`
-- = Spj build=6aa459b3cf60b2f0 refresh=1eb812cb9fe12c33 chunk-units=26b5dc74afb2cf87 units=1913c50f17d84586
CREATE VIEW v AS SELECT d.id FROM (SELECT id FROM orders) d WHERE EXISTS (SELECT 1 FROM customers c WHERE c.id = d.id)
-- = Spj build=bc761a9dd9372862 refresh=0ac95ee09ad7d6d0 chunk-units=19b4f7e113374428 units=5a06873b3db31b8d seed=e37086300ee48df5
CREATE VIEW v AS select `d`.`id` AS `id` from (select `db`.`orders`.`id` AS `id` from `db`.`orders`) `d` where exists(select 1 from `db`.`customers` `c` where (`c`.`id` = `d`.`id`))
-- = Full("EXISTS subquery over `customers`: the units a cascade from `regions` changes are not known") full=1c6f80bbc215ecec
CREATE VIEW v AS SELECT id FROM orders
-- = Spj build=9df82ebdcac199a5 refresh=b3687fdcbeed2db5 chunk-units=903bb4fe2aa98ddc units=7ad9676d729b58a0
CREATE VIEW v AS select `db`.`customers`.`id` AS `id` from `db`.`customers`
-- = Spj build=4cdcee8b8b3d572a refresh=e6a300b711238579 chunk-units=7b9359e5b1a4828e units=9e716e40fc9d66d6 seed=e37086300ee48df5
CREATE VIEW v AS select `db`.`regions`.`id` AS `id` from `db`.`regions`
-- = Spj build=1e8c82c94b4dba7e refresh=06677d34df467ace chunk-units=d42ab5b1c7fb555b units=7aa75e1711434e7e
-- src/analyzer/tests/jsonb_units.rs
CREATE VIEW v AS SELECT grp, doc -> '$.a' AS k, COUNT(*) AS n FROM docs GROUP BY grp, k
-- = Full("group key `doc -> '$.a'` is a JSON value computed by a function (MariaDB compares it as JSON, its unit filter as text): group by the column, or by its text with ->> / JSON_UNQUOTE") full=edb8a23bd37cdb77
CREATE VIEW v AS SELECT DISTINCT doc -> '$.a' AS k FROM docs
-- = Full("group key `doc -> '$.a'` is a JSON value computed by a function (MariaDB compares it as JSON, its unit filter as text): group by the column, or by its text with ->> / JSON_UNQUOTE") full=bf03baa286409aed
CREATE VIEW v AS SELECT grp, JSON_EXTRACT(doc, '$.a') AS k, COUNT(*) AS n FROM docs GROUP BY grp, k
-- = Full("group key `JSON_EXTRACT(doc, '$.a')` is a JSON value computed by a function (MariaDB compares it as JSON, its unit filter as text): group by the column, or by its text with ->> / JSON_UNQUOTE") full=0d49fe80c32dae71
CREATE VIEW v AS SELECT grp, JSON_OBJECT('k', doc) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k
-- = Full("group key `JSON_OBJECT('k', doc)` is a JSON value computed by a function (MariaDB compares it as JSON, its unit filter as text): group by the column, or by its text with ->> / JSON_UNQUOTE") full=03993558e353bd08
CREATE VIEW v AS SELECT doc -> '$.a' AS k, COUNT(*) AS n FROM docs GROUP BY k
-- = Full("group key `doc -> '$.a'` is a JSON value computed by a function (MariaDB compares it as JSON, its unit filter as text): group by the column, or by its text with ->> / JSON_UNQUOTE") full=d94a614403362071
CREATE VIEW v AS SELECT grp, jsonb_build_object('g', grp) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k
-- = Full("unknown function JSONB_BUILD_OBJECT: not a built-in lazyview knows to be deterministic on this server") full=df1cb95eddc875c1
CREATE VIEW v AS SELECT grp, to_jsonb(grp) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k
-- = Full("unknown function TO_JSONB: not a built-in lazyview knows to be deterministic on this server") full=bad9b2ec0b5314cc
CREATE VIEW v AS SELECT grp, JSON_OBJECT('k', grp) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k
-- = Grouped build=2a856d1e07306028 refresh=4504a822555c8c8b chunk-units=41a3db23b0547b62 units=03fc969eacb512fe
CREATE VIEW v AS SELECT DISTINCT doc ->> '$.a' AS a FROM docs
-- = Grouped build=5f08f07422815a04 refresh=03db63097a1901f5 chunk-units=64b573267faecc58 units=e30e65cab109a6a2 lookup=396a56346d1c8cc7
CREATE VIEW v AS SELECT grp, doc -> '$.a' AS k, doc ->> '$.b' AS a, COUNT(*) AS n FROM docs GROUP BY grp, k, a
-- = Full("group key `doc -> '$.a'` is a JSON value computed by a function (MariaDB compares it as JSON, its unit filter as text): group by the column, or by its text with ->> / JSON_UNQUOTE") full=eeebd3d028606d7b
CREATE VIEW v AS WITH d AS (SELECT grp, doc -> '$.a' AS k, COUNT(*) AS n FROM docs GROUP BY grp, k) SELECT d.grp, d.k, d.n FROM d
-- = Full("group key `(`docs`.doc -> '$.a')` is a JSON value computed by a function (MariaDB compares it as JSON, its unit filter as text): group by the column, or by its text with ->> / JSON_UNQUOTE") full=569d0e1d38313502
CREATE VIEW v AS SELECT d.grp, d.k, d.n FROM (SELECT grp, doc -> '$.a' AS k, COUNT(*) AS n FROM docs GROUP BY grp, k) d
-- = Full("group key `(`docs`.doc -> '$.a')` is a JSON value computed by a function (MariaDB compares it as JSON, its unit filter as text): group by the column, or by its text with ->> / JSON_UNQUOTE") full=66d56f129bcbfa6c
CREATE VIEW v AS WITH d AS (SELECT grp, doc, COUNT(*) AS n FROM docs GROUP BY grp, doc) SELECT d.grp, d.doc, d.n FROM d
-- = Full("JSON value `docs.doc` in a composite group key: MySQL compares JSON by representation in multi-row IN lists") full=6f6bc4dd7132a254
CREATE VIEW v AS SELECT d.grp, d.doc, d.n FROM (SELECT grp, doc, COUNT(*) AS n FROM docs GROUP BY grp, doc) d
-- = Full("JSON value `docs.doc` in a composite group key: MySQL compares JSON by representation in multi-row IN lists") full=a04a45cc85bffdcf
CREATE VIEW v AS SELECT e.g, e.k, e.n FROM (SELECT grp AS g, doc AS k, COUNT(*) AS n FROM docs GROUP BY grp, doc) e
-- = Full("JSON value `docs.doc` in a composite group key: MySQL compares JSON by representation in multi-row IN lists") full=590f520d50d742e7
CREATE VIEW v AS WITH d AS (SELECT doc, COUNT(*) AS n FROM docs GROUP BY doc) SELECT d.doc, d.n FROM d
-- = Grouped build=2e72053079cede2d refresh=0355bff43f756770 chunk-units=336889a7e7030ced units=ff294fa057b78230 lookup=ccab8f5531cd138e
CREATE VIEW v AS SELECT d.grp, d.a, d.n FROM (SELECT grp, doc ->> '$.a' AS a, COUNT(*) AS n FROM docs GROUP BY grp, a) d
-- = Grouped build=056f6dd00ecfb1bc refresh=5639e46c7e27b6db chunk-units=26d4937ce50d665c partial=ffe924caa97584ec units=2c53bb3b20a411c0
-- src/analyzer/tests/naming.rs
CREATE VIEW v AS (SELECT id, total FROM orders) UNION ALL (SELECT id, price FROM order_items) ORDER BY total DESC LIMIT 5
-- = Full("ORDER BY … LIMIT over a UNION ALL") full=b3c37a0300a897c0
CREATE VIEW v AS SELECT id FROM orders UNION SELECT id FROM customers ORDER BY id LIMIT 5
-- = Full("ORDER BY … LIMIT over a UNION") full=651ee8afffc2a892
CREATE VIEW v AS SELECT c.id, (SELECT COUNT(*) FROM orders o WHERE o.customer_id = c.id) AS n FROM customers c
-- = Full("correlated aggregate subquery in the SELECT list") full=08e0b6fc48cc49c1
CREATE VIEW v AS SELECT o.id, (SELECT SUM(i.price) FROM order_items i WHERE i.order_id = o.id AND i.qty > 1) AS paid FROM orders o
-- = Full("correlated aggregate subquery in the SELECT list") full=9135620b06408837
CREATE VIEW v AS SELECT id FROM orders o WHERE o.total > (SELECT AVG(total) FROM orders)
-- = Full("uncorrelated aggregate subquery in the WHERE clause") full=d0332f4636eb4145
CREATE VIEW v AS SELECT d.id FROM (SELECT id, total FROM orders) d ORDER BY d.total DESC LIMIT 2
-- = Global build=efacf963353c55c9
CREATE VIEW v AS SELECT `orders`.id AS `id` FROM orders ORDER BY `orders`.total DESC LIMIT 2
-- = Global build=efacf963353c55c9
CREATE VIEW v AS WITH c AS (SELECT id, total, customer_id FROM orders) SELECT c.id FROM c ORDER BY c.total DESC LIMIT 2
-- = Global build=efacf963353c55c9
CREATE VIEW v AS SELECT d.customer_id, COUNT(*) AS n FROM (SELECT customer_id, total FROM orders) d GROUP BY d.customer_id ORDER BY SUM(d.total) DESC LIMIT 2
-- = Global build=b54abd2ac467fed3
CREATE VIEW v AS SELECT `orders`.customer_id AS `customer_id`, COUNT(*) AS n FROM orders GROUP BY `orders`.customer_id ORDER BY SUM(`orders`.total) DESC LIMIT 2
-- = Global build=b54abd2ac467fed3
CREATE VIEW v AS SELECT o.id FROM orders o ORDER BY (SELECT MAX(i.price) FROM order_items i WHERE i.order_id = o.id) DESC, o.id LIMIT 2
-- = Global build=a12b9e0a42020851
CREATE VIEW v AS SELECT o.id FROM orders o ORDER BY (SELECT c.name FROM customers c WHERE c.id = o.customer_id), o.id LIMIT 2
-- = Global build=9c4a47f48867b6be
CREATE VIEW v AS SELECT o.id FROM orders o ORDER BY o.total = (SELECT MAX(i.price) FROM order_items i), o.id LIMIT 2
-- = Global build=4133a17bea4ce356
CREATE VIEW v AS SELECT o.id FROM orders o ORDER BY (SELECT COUNT(*) FROM (SELECT * FROM order_items) x) LIMIT 2
-- = Global build=b041fc6994a1841a
CREATE VIEW v AS SELECT id FROM orders ORDER BY RAND() LIMIT 2
-- = Full("non-deterministic function RAND in the ORDER BY of a top-N view") full=bce2e499df977596
CREATE VIEW v AS SELECT id FROM orders ORDER BY id + 0 * UNIX_TIMESTAMP(), id LIMIT 2
-- = Full("non-deterministic function UNIX_TIMESTAMP in the ORDER BY of a top-N view") full=8f39a35113374566
CREATE VIEW v AS SELECT o.id FROM orders o ORDER BY (SELECT MAX(i.price) FROM order_items i WHERE i.qty > RAND()) LIMIT 2
-- = Full("non-deterministic function RAND in the ORDER BY of a top-N view") full=9066a15b6c9b1437
CREATE VIEW v AS SELECT o.id FROM orders o ORDER BY (SELECT MAX(i.price) FROM order_items i WHERE i.order_id = o.id)
-- = Spj build=648e69ec05235f38 refresh=1f108a33ecb42085 chunk-units=e65ae1f1cf53ff56 units=6c62a713c2d8bc08
CREATE VIEW v AS SELECT d.id FROM (SELECT id, total FROM orders) d ORDER BY (SELECT MAX(i.price) FROM order_items i WHERE i.order_id = d.id) LIMIT 2
-- = Full("subquery in the ORDER BY of a top-N view over derived table `d`") full=873d9ddd22436d6a
CREATE VIEW v AS SELECT o.id FROM orders o WHERE o.customer_id IN (SELECT id FROM customers) ORDER BY (SELECT MAX(i.price) FROM order_items i WHERE i.order_id = o.id), o.id LIMIT 2
-- = Full("subquery in the ORDER BY of a top-N view whose other subqueries, DISTINCT or joins are rewritten") full=a4dab82936080468
CREATE VIEW v AS SELECT o.id FROM orders o WHERE o.note <> 'a␊b' AND EXISTS (SELECT 1 FROM order_items i WHERE i.order_id = o.id AND i.qty > 2)
-- = Spj build=001bac7a47941d33 refresh=792889225a5d96f5 chunk-units=e4f567bfead6843d units=7bff5998dd1ca2e1
CREATE VIEW v AS SELECT o.id, c.name, r.name AS region FROM orders o LEFT JOIN (customers c JOIN regions r ON r.id = c.region_id) ON c.id = o.customer_id
-- = Full("parenthesized join (customers c JOIN regions r ON r.id = c.region_id) that cannot be flattened into the FROM chain") full=d3cc78d4d8cf3e5d
CREATE VIEW v AS SELECT o.id, (SELECT o.note FROM regions r WHERE r.id = o.id * 10) AS v FROM orders o
-- = Spj build=699169a2439cbb49 refresh=7c6a4719cfd1bdb1 chunk-units=f65c22b2c714bc35 units=113bd86b72b0ca9b keys=cd7b820353e50eb1
CREATE VIEW v AS SELECT o.id, (SELECT o.id * 2 FROM regions r WHERE r.id = o.id * 10) AS v FROM orders o
-- = Spj build=0fad2e7117850a84 refresh=b0ed00ebb15e25ed chunk-units=f65c22b2c714bc35 units=113bd86b72b0ca9b keys=cd7b820353e50eb1
CREATE VIEW v AS SELECT o.id, (SELECT CONCAT(o.note, 'x') FROM regions r WHERE r.id = o.id * 10) AS v FROM orders o
-- = Spj build=6ba8b4408ac8af45 refresh=3f661aa532a4a60a chunk-units=f65c22b2c714bc35 units=113bd86b72b0ca9b keys=cd7b820353e50eb1
CREATE VIEW v AS SELECT o.id, (SELECT 1 FROM regions r WHERE r.id = o.id * 10) AS v FROM orders o
-- = Spj build=ba3f5297487c31f2 refresh=caf86e494e47e3da chunk-units=f65c22b2c714bc35 units=113bd86b72b0ca9b keys=cd7b820353e50eb1
CREATE VIEW v AS SELECT o.id FROM orders o WHERE (SELECT o.note FROM regions r WHERE r.id = o.id * 10) IS NULL
-- = Spj build=79f5fe68af216890 refresh=744581870f149d6f chunk-units=fa26b16212aba576 units=fd5e5229d58b54d0 lookup=4f88872c21c50273
CREATE VIEW v AS SELECT o.id, (SELECT r.name FROM regions r WHERE r.id = o.id * 10) AS v FROM orders o
-- = Spj build=53b60237f46e38a1 refresh=9014200019ddfe47 chunk-units=f65c22b2c714bc35 units=113bd86b72b0ca9b keys=cd7b820353e50eb1
-- src/analyzer/tests/semi_joins.rs
CREATE VIEW v AS SELECT d.id FROM (SELECT o.id, o.customer_id FROM orders o) d WHERE EXISTS (SELECT 1 FROM orders o JOIN order_items p ON p.order_id = o.id WHERE o.customer_id = d.customer_id AND p.qty > 4)
-- = Full("EXISTS subquery over `order_items`: the units a cascade from `orders` changes are not known") full=0a989aa10fa648fd
CREATE VIEW v AS SELECT c.id FROM customers c WHERE c.region_id NOT IN (SELECT o.customer_id FROM orders o WHERE o.total > 400)
-- = Spj build=42cfcc2b7f0fed94 refresh=4a981ca8aca1c7f9 chunk-units=6fe6d4aa714d0417 units=f79534e956d438bd lookup=908724000be291cd seed=e37086300ee48df5
CREATE VIEW v AS SELECT c.id FROM customers c WHERE c.id NOT IN (SELECT o.customer_id FROM orders o JOIN order_items i ON i.order_id = o.id WHERE i.qty > 4)
-- = Full("IN subquery over `order_items`: the units a cascade from `orders` changes are not known") full=e6103719645ecb37
CREATE VIEW v AS SELECT o.id, d.id AS c FROM orders o LEFT JOIN (SELECT id FROM customers WHERE region_id NOT IN (SELECT r.id FROM regions r WHERE r.name = 'x')) d ON d.id = o.customer_id
-- = Full("IN subquery in a derived table or CTE on the NULL side of a LEFT JOIN") full=4c5a628905b215bf
CREATE VIEW v AS SELECT o.id FROM orders o ORDER BY o.customer_id NOT IN (SELECT id FROM customers WHERE region_id = 1), o.id LIMIT 2
-- = Full("NOT IN subquery in the ORDER BY of a top-N view (MariaDB re-executes it with a stale result): write NOT EXISTS") full=64d33c410a94a6db
CREATE VIEW v AS SELECT c.id FROM customers c WHERE c.id NOT IN (SELECT o.customer_id FROM orders o WHERE o.total > 5)
-- = Spj build=461ee79eb0353abe refresh=b8c22a3fad0774b5 chunk-units=f05fc7be4b955b2b units=26161b8489942504 lookup=26952e1a641912bd seed=e37086300ee48df5
CREATE VIEW v AS SELECT o.id FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE c.id NOT IN (SELECT r.id FROM regions r)
-- = Spj build=ed566f15625510d0 refresh=43cd18f8e1e549b5 chunk-units=65a60e510337a1ca units=c6cb8c6c40547aa8 lookup=f07ec0638cc86b2c combination=7539b167d8719778 hop=50b16e32ae35cfbb seed=e37086300ee48df5
CREATE VIEW v AS SELECT cu.id FROM customers cu WHERE cu.name IN (SELECT c.code FROM codes c WHERE c.v > 1)
-- = Spj build=48d0a18a6f6005db refresh=310e2b637cbca8a0 chunk-units=fcb7b5d34e279c71 units=bcc001d8b07f2df0 keys=1751656aa4081b88 hop=9b584b5e9565d351 seed=6543314fe8388aec
CREATE VIEW v AS SELECT r.id FROM refs r WHERE r.code IN (SELECT c.code FROM codes c WHERE c.v > 1)
-- = Spj build=b6a1b8a1073441a8 refresh=0bd0e6f39cba0cd4 chunk-units=2f35aed17f8e9c02 units=16ab348302852d84 lookup=4d69abea4808c85a
CREATE TABLE s_str (id INT PRIMARY KEY, code VARCHAR(20) NOT NULL UNIQUE, v INT)
CREATE VIEW v AS SELECT c.id FROM c WHERE c.num IN (SELECT s.code FROM s_str s)
-- = Spj build=a2178cecd1e1736a refresh=49fe09d86944d2ca chunk-units=f3c462645bb59afc units=4c631f126192bc6b lookup=827eea0dd4ba3f81
CREATE VIEW v AS SELECT c.id FROM c WHERE EXISTS (SELECT 1 FROM s_str s WHERE s.code = c.num)
-- = Spj build=d52d1ee7adbca291 refresh=e4df27d03f793e4d chunk-units=07c0a9815c0de377 units=ff9dbf1d8bdc9f29 lookup=827eea0dd4ba3f81
CREATE TABLE s_spk (code VARCHAR(20) PRIMARY KEY, v INT)
CREATE VIEW v AS SELECT c.id FROM c WHERE c.num IN (SELECT s.code FROM s_spk s)
-- = Spj build=7fd6158c06384201 refresh=bffed2afe69eb82a chunk-units=33479ad1fb28c3cd units=c74d8db32c61bddb lookup=827eea0dd4ba3f81
CREATE TABLE s_int (id INT PRIMARY KEY, code INT NOT NULL UNIQUE, v INT)
CREATE VIEW v AS SELECT c.id FROM c WHERE c.num IN (SELECT s.code FROM s_int s)
-- = Spj build=71f704176e5409f6 refresh=a1b6800c76fd04e9 chunk-units=dcaa3add105cc92f units=088db88bd3c22db7 keys=a355c3cd244bfb39 hop=bbbda6731b8359d0
CREATE VIEW v AS SELECT c.id FROM c WHERE c.num * 2 + 1 IN (SELECT s.code FROM s_int s)
-- = Spj build=0b53acfa9f716064 refresh=dfef6302fe4aea10 chunk-units=5354b2b76ca9f534 units=d79f62435f299a04 keys=4f948584be39cbdf
CREATE VIEW v AS SELECT c.id FROM c WHERE c.name IN (SELECT s.code FROM s_str s)
-- = Spj build=836ff7f500bf8908 refresh=eec04d2d1fae0643 chunk-units=9c49bac5f4d6122e units=d7a9d16b2f0ec820 keys=46e8736af0612db0 hop=de9b60b0cbf30adb
CREATE VIEW v AS SELECT c.id FROM c WHERE c.name IN (SELECT s.code FROM s_spk s)
-- = Spj build=cc19ebe747a5976f refresh=df36e890a32b0df0 chunk-units=8a1b5ddb19412ec5 units=ece5c7859e937ee8 keys=79f922276d74553a hop=de9b60b0cbf30adb
CREATE VIEW v AS SELECT c.id, (SELECT s.v FROM s_str s WHERE s.code = c.num) AS v FROM c
-- = Full("subquery") full=8acd67ac390ff544
CREATE VIEW v AS SELECT c.id, (SELECT s.v FROM s_spk s WHERE s.code = c.num) AS v FROM c
-- = Full("subquery") full=9758a549c5f480b8
CREATE VIEW v AS SELECT c.id, (SELECT b.v FROM s_bin b WHERE b.code = c.name COLLATE utf8mb4_general_ci) AS v FROM c
-- = Full("subquery") full=da93ec055f0d936b
CREATE VIEW v AS SELECT c.id, (SELECT s.v FROM s_int s WHERE s.code = c.num) AS v FROM c
-- = Spj build=70781f1b2f54fb58 refresh=88d46853a84e6426 chunk-units=10f11c7e38956337 units=385a47db20ebae79 keys=e7b5263a6dd90e06 hop=bbbda6731b8359d0
CREATE VIEW v AS SELECT c.id, (SELECT s.v FROM s_spk s WHERE s.code = c.name) AS v FROM c
-- = Spj build=617d5d5c27959870 refresh=1f90aabadef3198e chunk-units=a3a4a716b0a10ea2 units=1091b4bef4a75283 keys=86edd44f6301794c hop=de9b60b0cbf30adb
CREATE VIEW v AS SELECT c.id FROM c WHERE EXISTS (SELECT 1 FROM s_str s WHERE c.num = s.code)
-- = Spj build=568599633db611a7 refresh=c1a175f7abc78ea9 chunk-units=336a4348043f8555 units=0307fd69fdc05d8e lookup=8955ee625bba1d1a
CREATE VIEW v AS SELECT c.id FROM c WHERE EXISTS (SELECT 1 FROM s_int s WHERE c.num = s.code)
-- = Spj build=5324c737e9f597cc refresh=b9a914b6eefb0925 chunk-units=ec698c440527d911 units=27d2b06b6a9eeee3 keys=34367d7da1eb2e49 hop=bbbda6731b8359d0
CREATE VIEW v AS SELECT c.id FROM c WHERE (c.num) IN (SELECT s.code FROM s_str s)
-- = Spj build=259fd298e3584244 refresh=e7c06a3bb85c82cb chunk-units=b57363f9c18edf9e units=64fdb6a94e153664 lookup=afed04d742f61e6b
CREATE VIEW v AS SELECT c.id FROM c WHERE (c.num) IN (SELECT (s.code) FROM s_int s)
-- = Spj build=18f03c0770879639 refresh=f633c56ffa83989f chunk-units=a20eaf307081537c units=58565abb7432cace keys=de61cf7d3aa636d1 hop=bbbda6731b8359d0
CREATE TABLE s_comp (a INT NOT NULL, b VARCHAR(20) NOT NULL, v INT, PRIMARY KEY (a, b))
CREATE VIEW v AS SELECT c.id FROM c WHERE (c.num, c.num) IN (SELECT s.a, s.b FROM s_comp s)
-- = Spj build=f6dcb9d1e17b1d0e refresh=253174f892a6ca38 chunk-units=cf61358565f278c6 units=0935bbfa0c40c666 lookup=11bcecfef1796aca
CREATE VIEW v AS SELECT c.id FROM c WHERE EXISTS (SELECT 1 FROM s_comp s WHERE s.a = c.num AND s.b = c.num)
-- = Spj build=6b1c2cac96f7737d refresh=166868e21dace8b1 chunk-units=be83d2321a3a6a78 units=e15029f3b556510a lookup=11bcecfef1796aca
CREATE VIEW v AS SELECT c.id FROM c WHERE (c.num, c.name) IN (SELECT s.a, s.b FROM s_comp s)
-- = Spj build=1a354ad8b444e16b refresh=e43fb651e1e87c2f chunk-units=e3416c55cddff35c units=4700953219649c68 keys=eb938e819cc310ab hop=bbbda6731b8359d0
CREATE VIEW v AS SELECT c.id FROM c WHERE EXISTS (SELECT 1 FROM s_comp s WHERE s.b = c.name AND s.a = c.num)
-- = Spj build=06ec927709582f18 refresh=58839133d585ea8b chunk-units=a754d2ccc8d2995b units=65503701f020d2d8 keys=695c60e77e2745e9 hop=de9b60b0cbf30adb
CREATE TABLE s_big (id INT PRIMARY KEY, code BIGINT NOT NULL UNIQUE, v INT)
CREATE VIEW v AS SELECT c.id FROM c WHERE c.num IN (SELECT s.code FROM s_big s)
-- = Spj build=cbee548be6e9514b refresh=82437d6ed9191cc3 chunk-units=88a8d9c9d0375ba0 units=fafb32d52547ae2b keys=adec3db4319d713a hop=bbbda6731b8359d0
CREATE VIEW v AS WITH t AS (SELECT c.id AS cid, c.num AS n FROM c) SELECT t.cid FROM t WHERE t.n IN (SELECT s.code FROM s_str s)
-- = Spj build=1785cfe8866fe8a5 refresh=5d554549ef37fd9a chunk-units=02cf93417cff16b2 units=bb151fcbcdbfe16a lookup=36010eb3eb7ad0b6
CREATE VIEW v AS WITH t AS (SELECT c.id AS cid, c.num AS n FROM c) SELECT t.cid FROM t WHERE t.n IN (SELECT s.code FROM s_int s)
-- = Spj build=af943fdde73d5f7e refresh=0ab4fa659a9b96d0 chunk-units=dcaa3add105cc92f units=088db88bd3c22db7 keys=a355c3cd244bfb39 hop=bbbda6731b8359d0
CREATE VIEW v AS SELECT x.cid FROM (SELECT c.id AS cid, c.num AS n FROM c) x WHERE EXISTS (SELECT 1 FROM s_str s WHERE s.code = x.n)
-- = Spj build=d7464bf0f3700811 refresh=9b31e5fe14e40294 chunk-units=a8f8bff4eb7ae50f units=9a466f25ad82564e lookup=36010eb3eb7ad0b6
CREATE VIEW v AS SELECT x.cid FROM (SELECT c.id AS cid, c.num AS n FROM c) x WHERE EXISTS (SELECT 1 FROM s_int s WHERE s.code = x.n)
-- = Spj build=af943fdde73d5f7e refresh=0ab4fa659a9b96d0 chunk-units=dcaa3add105cc92f units=088db88bd3c22db7 keys=a355c3cd244bfb39 hop=bbbda6731b8359d0
CREATE VIEW v AS WITH t AS (SELECT c.id FROM c WHERE c.num IN (SELECT s.code FROM s_str s)) SELECT id FROM t
-- = Spj build=5f87ab7aa872cfb7 refresh=1573e8e1043a4a20 chunk-units=02cf93417cff16b2 units=bb151fcbcdbfe16a lookup=36010eb3eb7ad0b6
CREATE VIEW v AS WITH t AS (SELECT c.id FROM c WHERE c.num IN (SELECT s.code FROM s_int s)) SELECT id FROM t
-- = Spj build=71f704176e5409f6 refresh=a1b6800c76fd04e9 chunk-units=dcaa3add105cc92f units=088db88bd3c22db7 keys=a355c3cd244bfb39 hop=bbbda6731b8359d0
CREATE VIEW v AS SELECT c.id FROM c JOIN d ON d.c_id = c.id WHERE d.num IN (SELECT s.code FROM s_str s)
-- = Spj build=7a4187ebfd649261 refresh=706ce91c172b8bd9 chunk-units=3cea4a618a0f6fa4 units=8e08d1a53900c7e6 lookup=65fd8365ded1b2c6
CREATE VIEW v AS SELECT c.id FROM c JOIN d ON d.c_id = c.id WHERE d.code IN (SELECT s.code FROM s_str s)
-- = Full("internal analyzer error: cannot resolve column d.code") full=fad85a67a4d5559d
CREATE VIEW v AS SELECT c.id, (SELECT s.v FROM s_str s WHERE c.num = s.code) AS v FROM c
-- = Full("subquery") full=01c1faddd7fc3db0
CREATE VIEW v AS SELECT c.id, (SELECT s.v FROM s_int s WHERE c.num = s.code) AS v FROM c
-- = Spj build=440913bc94c634f6 refresh=938d5d88e7ff4cc1 chunk-units=f142d2b3f87b2d86 units=c80ba5cf3cb2c64f keys=91d99399255c6e7c hop=bbbda6731b8359d0
CREATE VIEW v AS SELECT c.id FROM c WHERE (SELECT s.v FROM s_str s WHERE s.code = c.num) > 1
-- = Full("subquery") full=97dabe9cf101af64
CREATE VIEW v AS SELECT c.id FROM c WHERE (SELECT s.v FROM s_int s WHERE s.code = c.num) > 1
-- = Spj build=f6e629dab8828228 refresh=ab5307f02e09382d chunk-units=3ddcfbc6bd345b15 units=c510cc5d019ed6a4 keys=f6936e6739f3e4fb hop=bbbda6731b8359d0
CREATE VIEW v AS SELECT c.id, (SELECT s.v FROM s_comp s WHERE s.a = c.num AND s.b = c.num) AS v FROM c
-- = Full("subquery") full=ceac006d77ae8586
CREATE VIEW v AS SELECT c.id, (SELECT s.v FROM s_comp s WHERE s.a = c.num AND s.b = c.name) AS v FROM c
-- = Spj build=1a326298d4cad74b refresh=af3d273ed551878b chunk-units=d1b922dfe610abaf units=11279a9df07700af keys=c0e346519ca040cc hop=bbbda6731b8359d0
CREATE VIEW v AS SELECT c.id, (SELECT s.v FROM s_big s WHERE s.code = d.num) AS v FROM c JOIN d ON d.c_id = c.id
-- = Spj build=06d601359b7f7dac refresh=388b3cb78471a01f chunk-units=cfa5b50954f6f612 units=98b18fc46c8a446e keys=1fbb845569989036 hop=89020d423f51c88d
CREATE TABLE k_ts (id INT PRIMARY KEY, k TIMESTAMP NOT NULL UNIQUE, v INT)
CREATE VIEW v AS SELECT c.id FROM c WHERE c.dt IN (SELECT s.k FROM k_ts s)
-- = Spj build=ea09c9071c5024d2 refresh=1a9599e066452817 chunk-units=d01a8f098373b59b units=299fe1eb1bf0fccf lookup=9150f796ad7e2a60
CREATE VIEW v AS SELECT c.id FROM c WHERE EXISTS (SELECT 1 FROM k_ts s WHERE s.k = c.dt)
-- = Spj build=fc806c41aa9e2a56 refresh=7a1bfb987e6886c9 chunk-units=f0c81132c61efff4 units=1c82a003b68142c8 lookup=9150f796ad7e2a60
CREATE VIEW v AS SELECT c.id FROM c WHERE c.ts IN (SELECT s.k FROM k_ts s)
-- = Spj build=0923373f998028c0 refresh=6b8d3a58b92070c4 chunk-units=daaed301ad44ee50 units=5a3f05a5d891b5c4 lookup=83bde1c210686d80
CREATE TABLE k_tspk (k TIMESTAMP PRIMARY KEY, v INT)
CREATE VIEW v AS SELECT c.id FROM c WHERE c.ts IN (SELECT s.k FROM k_tspk s)
-- = Spj build=834e11aa0aa74579 refresh=939d9f85d88fc85a chunk-units=701e0de30be28e28 units=3414ec65c908a4b1 lookup=83bde1c210686d80
CREATE TABLE k_dt (id INT PRIMARY KEY, k DATETIME NOT NULL UNIQUE, v INT)
CREATE VIEW v AS SELECT c.id FROM c WHERE c.ts IN (SELECT s.k FROM k_dt s)
-- = Spj build=7a1b7acd2617a062 refresh=778397a8ccd056c2 chunk-units=a627facc0f7f4eee units=6569f71e7cdfde0e lookup=2a8d6195bbee3b27
CREATE VIEW v AS SELECT c.id FROM c WHERE c.dt IN (SELECT s.k FROM k_dt s)
-- = Spj build=f79ca788f6e7f885 refresh=4aa50920f410b17a chunk-units=e41effd8ede482ea units=3c061b19936a732a keys=0d2b0d7c1e43775e hop=073ee76fca8425be
CREATE VIEW v AS SELECT c.id, (SELECT s.v FROM k_ts s WHERE s.k = c.dt) AS v FROM c
-- = Full("subquery") full=e30dd06b25c768fa
CREATE VIEW v AS SELECT c.id, (SELECT s.v FROM k_tspk s WHERE s.k = c.ts) AS v FROM c
-- = Full("subquery") full=52df6bd69a127267
CREATE VIEW v AS SELECT c.id, (SELECT s.v FROM k_dt s WHERE s.k = c.ts) AS v FROM c
-- = Full("subquery") full=3d908e17fe99e33d
CREATE VIEW v AS SELECT c.id, (SELECT s.v FROM k_dt s WHERE s.k = c.dt) AS v FROM c
-- = Spj build=5394309340a53524 refresh=ffb90abcfd711065 chunk-units=d859adb9707beb60 units=51625680ad35cd0d keys=c2c52dc42b77b83a hop=073ee76fca8425be
CREATE VIEW v AS WITH t AS (SELECT ts, COUNT(*) AS n FROM c GROUP BY ts) SELECT s.id, t.n FROM k_ts s JOIN t ON t.ts = s.k
-- = Full("GROUP BY in CTE `t` joined to other tables") full=753dfaf65bb1cfbc
CREATE VIEW v AS WITH t AS (SELECT dt, COUNT(*) AS n FROM c GROUP BY dt) SELECT s.id, t.n FROM k_dt s JOIN t ON t.dt = s.k
-- = Grouped build=cb29e412ce327f20 refresh=a2e76a4cb1b6eca1 chunk-units=a954f9df21c7c76f units=71accdddbefdc8d0
-- src/analyzer/tests/virtuals.rs
CREATE TABLE g1 (id INT PRIMARY KEY, a INT, b INT, d DOUBLE, s VARCHAR(20), gi INT GENERATED ALWAYS AS (a / 3) VIRTUAL, gsum INT GENERATED ALWAYS AS (a + b) VIRTUAL, gchain INT GENERATED ALWAYS AS (gi * 10) VIRTUAL, gd INT GENERATED ALWAYS AS (d * 2) VIRTUAL, gbin VARCHAR(20) COLLATE utf8mb4_bin GENERATED ALWAYS AS (LOWER(s)) VIRTUAL, gdate DATE GENERATED ALWAYS AS (s) VIRTUAL, gf FLOAT GENERATED ALWAYS AS (a / 3) VIRTUAL, gshort VARCHAR(3) GENERATED ALWAYS AS (s) VIRTUAL)
CREATE VIEW v AS SELECT id, gi, gd FROM g1 WHERE gi = 0
-- = Spj build=3a3f8bb63eca1425 refresh=745c956e9e908677 chunk-units=f7fa9672ffe98a6c units=9017994e54f561ab
CREATE VIEW v AS SELECT gbin, COUNT(*) AS n FROM g1 GROUP BY gbin
-- = Grouped build=224678626e012e58 refresh=58199159bcbfa450 chunk-units=d7ad0ba03abc8c19 units=caa7879f70ce78e2 lookup=1a430cb3ea6844b5
CREATE VIEW v AS SELECT id FROM g1 WHERE gdate = '2026-01-01'
-- = Full("VIRTUAL generated column `g1`.`gdate` of type date: no exact SQL conversion of its expression (a string) to that type") full=d23f769f586f3556
CREATE VIEW v AS SELECT gchain, COUNT(*) AS n FROM g1 GROUP BY gchain
-- = Grouped build=e38c04160cdb76d9 refresh=e9f22fc8109aeb85 chunk-units=8ae5a68e0785f8a9 units=c34b505b61e3f16f lookup=07eedd31c03eedf6
CREATE VIEW v AS SELECT gi + 1, COUNT(*) AS n FROM g1 GROUP BY gi + 1
-- = Grouped build=821fef0fe58f8a89 refresh=de419337e15abf23 chunk-units=b606f8b3abf73afb units=e9f2f579f5bfc10a lookup=0ca635552572f7eb
CREATE VIEW v AS SELECT id, SUM(a) OVER (PARTITION BY gsum) AS s FROM g1
-- = Grouped build=e6c5c185bace22ec refresh=dc3c9675d1518889 chunk-units=46c7774afb9581fb units=8b63247209b0d461 lookup=b014dcb09d8d8e52
CREATE VIEW v AS SELECT r.id, r.w FROM r WHERE r.w IN (SELECT g.gsum FROM g1 g)
-- = Spj build=317b1efc357f5d68 refresh=459fc7093480fa6f chunk-units=ce3bab0670c68a67 units=c73dc90bef84ec90 lookup=f0de81d10996a8af
CREATE VIEW v AS SELECT r.id, r.w FROM r WHERE EXISTS (SELECT 1 FROM g1 g WHERE g.gsum = r.w)
-- = Spj build=2a2e2cbad51783a5 refresh=e0c7bd4d77040760 chunk-units=5128bff570487ca0 units=64b022c19c2f1629 lookup=f0de81d10996a8af
CREATE VIEW v AS SELECT r.id, r.w FROM r WHERE r.w NOT IN (SELECT g.gsum FROM g1 g)
-- = Spj build=cdf0fc9725fe035c refresh=fb30de82537a9d64 chunk-units=8e2c74c6d9de0fa6 units=b2929b6f84c254eb lookup=99cda5c7efbd49cd
CREATE VIEW v AS SELECT id, gf FROM g1
-- = Full("VIRTUAL generated column `g1`.`gf` of type float: no exact SQL conversion of its expression (an exact number) to that type") full=5354b012e46336b0
CREATE VIEW v AS SELECT gshort, COUNT(*) FROM g1 GROUP BY gshort
-- = Grouped build=ebebf78fa6397b06 refresh=e3603b424f23db0e chunk-units=68c849e462772a92 units=b6e30887b1604fc3 lookup=8fd1947838252f5b
CREATE VIEW v AS SELECT r.id FROM r WHERE r.w IN (SELECT g.gf FROM g1 g)
-- = Full("IN subquery reading VIRTUAL generated column `g1`.`gf` of type float: no exact SQL conversion of its expression (an exact number) to that type") full=3bee2652396edb39
CREATE VIEW v AS SELECT id FROM g1 WHERE gbin = 'x' COLLATE utf8mb4_general_ci
-- = Full("VIRTUAL generated column `g1`.`gbin` next to an explicit COLLATE (its inlined form has an explicit collation)") full=e77dc173fb75b0ec
-- src/analyzer/tests_rename.rs
CREATE VIEW v AS SELECT customer_id, s FROM t WHERE customer_id > 3 AND n > 1
-- = Spj build=e1b64e6b2254326e refresh=ae493022ffb4b356 chunk-units=c9cdaef79b93f4af units=d44556234d52f711
CREATE VIEW v AS SELECT c.name, t.s FROM customers c JOIN t ON t.customer_id = c.id
-- = Spj build=cc86ac839e00207f refresh=702bffe2201661fc chunk-units=225c3f0b9a5fad58 units=9fdc78e9a5104a34 seed=e37086300ee48df5
CREATE VIEW v AS SELECT id, gi, gsum FROM g1 WHERE gi = 0
-- = Spj build=7179dd0478cb23f8 refresh=6315a10352a4cb12 chunk-units=f7fa9672ffe98a6c units=9017994e54f561ab
CREATE VIEW v AS SELECT o.id, o.total FROM orders o WHERE o.customer_id IN (SELECT g.gsum FROM g1 g)
-- = Spj build=1e2e12fd45b2ff13 refresh=b98dbb0d921e7959 chunk-units=9c62584b045032f1 units=e8ed6a8d2459d888 lookup=8c3eb9f11b526379
CREATE VIEW v AS SELECT o.id FROM orders o WHERE EXISTS (SELECT 1 FROM g1 g WHERE g.gsum = o.customer_id)
-- = Spj build=ae39622b616536c7 refresh=151acc423afe409c chunk-units=6db7692eaef25867 units=0ee10feea34feb3d lookup=8c3eb9f11b526379
CREATE TABLE entity (id INT NOT NULL PRIMARY KEY, label VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin, ref_id INT, KEY k_label (label(8)), CONSTRAINT fk_ref FOREIGN KEY (ref_id) REFERENCES entity (id) ON DELETE CASCADE) ENGINE=InnoDB
CREATE VIEW per_k AS SELECT label AS k, COUNT(*) AS n FROM entity GROUP BY label
-- = Grouped build=cb6038515afb8f27 refresh=be688c8cbc0297a3 chunk-units=2e985e5898c53a0f units=b194bd5c2ea2245e seed=656705b3826ea65e
CREATE VIEW w AS SELECT label FROM entity WITH CASCADED CHECK OPTION
-- = Spj build=d2e9989e5e48733f refresh=18da7b85f2bc78aa chunk-units=8f94a7978ab69937 units=f762459ea6e1e19f seed=6794f925d140a5b3
CREATE VIEW Lz_Case AS SELECT label FROM entity
-- = Spj build=d2e9989e5e48733f refresh=18da7b85f2bc78aa chunk-units=8f94a7978ab69937 units=f762459ea6e1e19f seed=6794f925d140a5b3
CREATE TABLE entity (id INT PRIMARY KEY, `user` INT, version INT, score INT) ENGINE=InnoDB
CREATE VIEW v AS select `user`, score from entity where score > USER()
-- = Full("non-deterministic function USER") full=f5b9ccfa6f481350
CREATE VIEW v AS SELECT VERSION(), version FROM entity
-- = Spj build=4fc188f5b6bde9b0 refresh=e6104043986a2a19 chunk-units=8f94a7978ab69937 units=f762459ea6e1e19f
CREATE VIEW v AS SELECT version::version, CAST(version AS version) FROM entity
-- = Spj build=4f588713be04df7a refresh=7d4028de2b205b09 chunk-units=8f94a7978ab69937 units=f762459ea6e1e19f
CREATE TABLE t1 (id INT PRIMARY KEY, a INT, b INT)
CREATE VIEW v AS SELECT a AS INT1, b AS int3 FROM t1
-- = Spj build=09fe6d61005a5e76 refresh=80787e8a51d0b8c1 chunk-units=67bed567e248e817 units=408ea0b9a5da8828
CREATE VIEW v AS SELECT a FROM db.t1
-- = Spj build=44f3a908d5b055fe refresh=a46d4a474b91e651 chunk-units=d8397be2e9da5960 units=d131c484e64107b5
CREATE VIEW v AS SELECT VERSION(), COALESCE(version, '') FROM entity
-- = Spj build=4a422ab7ac075954 refresh=fd1de6ad8b9fdd87 chunk-units=8f94a7978ab69937 units=f762459ea6e1e19f
CREATE VIEW v AS SELECT score::score FROM entity
-- = Spj build=57ca08d1d80ea27f refresh=ba0e1586bc29a9ed chunk-units=8f94a7978ab69937 units=f762459ea6e1e19f
CREATE VIEW v AS SELECT CAST(score AS score) FROM entity
-- = Spj build=b969f8e2fbc96ba0 refresh=65c3ea71f380d520 chunk-units=8f94a7978ab69937 units=f762459ea6e1e19f
-- src/cascade.rs
CREATE VIEW v AS SELECT `id`, `p1`, `p2`, UNIX_TIMESTAMP(`ts`), CAST(`flag` AS UNSIGNED) FROM `db`.`items` WHERE `p1` IS NOT NULL AND `p2` IS NOT NULL
-- = Full("non-deterministic function UNIX_TIMESTAMP") full=7e299c8f785ca465
CREATE VIEW v AS SELECT `id`, `p1`, `p2`, UNIX_TIMESTAMP(`ts`), CAST(`flag` AS UNSIGNED) FROM `db`.`items` WHERE `p1` IS NOT NULL AND `p2` IS NOT NULL AND ((`ts` IN (2, 7)) OR (`p1` IN (5)))
-- = Full("non-deterministic function UNIX_TIMESTAMP") full=a53713f2d3caeb5d
-- src/catalog.rs
CREATE VIEW v AS SELECT id FROM t;;
-- = Spj build=c9f44200b32f51a4 refresh=b768d5d48390f52e chunk-units=757b1bcc08b56208 units=7be5af64387a45a5
CREATE VIEW v AS SELECT id, 'a;b' AS s FROM t -- trailing; comment
-- = Spj build=05c82c7bd72ecee2 refresh=42d4165c06761be0 chunk-units=757b1bcc08b56208 units=7be5af64387a45a5
CREATE VIEW v AS SELECT a OR 1 AS v FROM t
-- = Spj build=94a6e063956ef0cf refresh=a1257e629cbd4881 chunk-units=80f193f0f4679705 units=8f7cc178571a366f
-- src/dedup/acceptance.rs
CREATE VIEW v AS SELECT i.id, v.val, pv.val AS parent_val FROM items i JOIN item_values v ON v.item_id = i.id AND v.key_id = 99 AND v.scope_id = 0 JOIN item_links l ON l.child_id = i.id JOIN item_values pv ON pv.item_id = l.parent_id AND pv.key_id = 99 AND pv.scope_id = 0
-- = Spj build=53e44172982e8983 refresh=f7182669aac0cc8a chunk-units=8f71c2315f5b7ff9 units=eb7669fe9b094fb7 keys=161446063739f9c5 hop=a663b542f8a0fe2e seed=b8307c6515342df6
CREATE VIEW v AS SELECT i.id, i.owner_id FROM items i
-- = Spj build=aea9b087c39741d2 refresh=2c3db16cf3099a9f chunk-units=aeaa0533a032bab7 units=b9dae941455c32f8
CREATE VIEW v AS SELECT i.id, i.kind_id FROM items i
-- = Spj build=66b301613eebd198 refresh=a928329551ad9558 chunk-units=aeaa0533a032bab7 units=b9dae941455c32f8
-- src/dedup/consumer/tests.rs
CREATE VIEW v AS SELECT i.id, v.val FROM items i JOIN item_values v ON v.item_id = i.id AND v.key_id = 99 AND v.scope_id = 0
-- = Spj build=8243c43608b9cb20 refresh=3dca015104073da4 chunk-units=ed469af4ec3eb2b9 units=e25e364cd3997d18
CREATE VIEW v AS SELECT l.parent_id, i.id, MAX(v.val) AS v FROM item_links l JOIN items i ON i.id = l.child_id JOIN item_values v ON v.item_id = i.id AND v.key_id = 7 GROUP BY l.parent_id, i.id
-- = Grouped build=41719cfc33dbeacb refresh=c7479b16b3c68cb0 chunk-units=bab75098066d0dcb partial=412a12238f72a524 units=26cefb251a4cecc2
CREATE VIEW v AS SELECT v.item_id, v.key_id, MAX(v.val) AS m FROM item_values v GROUP BY v.item_id, v.key_id
-- = Grouped build=f18d3bdc6bd94b4b refresh=ad51642e713512c3 chunk-units=c52ab7128362521d units=aeb6ec2423119541 seed=689393309d946ac6
CREATE VIEW v AS SELECT l.child_id, l.parent_id FROM item_links l
-- = Spj build=9082e63eed0ea6af refresh=3acff9821df0305b chunk-units=0f99636883b3f4c1 units=18d2a2c82febcf7f
CREATE TABLE slugs (id INT PRIMARY KEY, slug VARCHAR(20) NOT NULL UNIQUE, kind_id INT)
CREATE VIEW v AS SELECT s.slug, s.kind_id FROM slugs s
-- = Spj build=620506f57fdfbea1 refresh=ed056671752ec9b9 chunk-units=d6df008cac856fdb units=c999e7b671a634df
CREATE TABLE tags (id INT PRIMARY KEY, code VARCHAR(20), kind_id INT)
CREATE VIEW v AS SELECT t.code, t.kind_id FROM tags t
-- = Spj build=1f1f0b42e4b15fa8 refresh=a0f560d9300a7ef2 chunk-units=9e80cd1033971b47 units=558d331f05c0d355
CREATE VIEW v AS SELECT i.id, v.val FROM items i JOIN item_values v ON v.item_id = i.id AND v.key_id = 98 AND v.scope_id = 0
-- = Spj build=7935a4ba08494669 refresh=ba58dc644254edac chunk-units=6b45264771c31da8 units=26c2b3eb02bbeb8b
CREATE VIEW v AS SELECT MAX(v.val) AS m FROM items i JOIN item_values v ON v.item_id = i.id
-- = Global build=03a714c5efbe5c8e
CREATE VIEW v AS SELECT l.parent_id, i.id, MAX(v1.val) AS a, MAX(v2.val) AS b FROM item_links l JOIN items i ON i.id = l.child_id JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 7 JOIN item_values v2 ON v2.key_id = l.parent_id GROUP BY l.parent_id, i.id
-- = Grouped build=f405bb56ecc54f9e refresh=73a029da0d3071f9 chunk-units=f611ec6300fbe011 partial=2b5e13a19362109c units=90867de474d74191 seed=689393309d946ac6
CREATE VIEW v AS SELECT i.owner_id, COUNT(*) n FROM items i GROUP BY i.owner_id
-- = Grouped build=e43b2f98a329ed9f refresh=e8a5f5bdd123fcf3 chunk-units=19c759b161cce070 units=5fe8aef8fc150df0
-- src/dedup/mod.rs
CREATE VIEW v AS SELECT id FROM items LIMIT 5
-- = Full("LIMIT without ORDER BY") full=6cc9ee3a785b53ba
CREATE VIEW v AS SELECT COUNT(*) n FROM items
-- = Global build=60032c6fd8a921b4
CREATE VIEW v AS SELECT k.id FROM kinds k
-- = Spj build=7ac19ad07a6078d9 refresh=505bf74b1bb1ee8d chunk-units=1a5cbde0d50069dc units=114503b94187c8c0
CREATE VIEW v AS SELECT o.id FROM owners o
-- = Spj build=4b93380472b5cd60 refresh=6ef5e2bde88c8ca8 chunk-units=a5ab60a6bac0735d units=da30dde6612c44fb
CREATE VIEW v AS SELECT v.item_id, v.key_id, v.scope_id FROM item_values v
-- = Spj build=34e62f4178c40982 refresh=504d1474ca109d18 chunk-units=0ff0dd9f663a8cee units=7eec3ef4fd72db8e seed=689393309d946ac6
CREATE VIEW v AS SELECT i.id AS unit_0, l.child_id, o.id AS unit_1 FROM items i JOIN item_links l ON l.parent_id = i.kind_id JOIN owners o ON o.id = l.parent_id
-- = Spj build=9f8c07d98cd112e3 refresh=437120e84be93c56 chunk-units=6cdd48320feab665 units=4a64fc9befd9b085 keys=734c1a212abb915f hop=6b7baf4eee95bad1
CREATE VIEW v AS SELECT x.id AS unit_0, y.child_id, z.id AS unit_1, k.id AS unit_2 FROM items x JOIN item_links y ON y.parent_id = x.kind_id JOIN owners z ON z.id = y.parent_id JOIN kinds k ON k.id = x.kind_id
-- = Spj build=2a9c9be93395ef31 refresh=f34acdde16475344 chunk-units=5cedc576d59bf42b units=227a4d0325d39047 keys=0c8d9ad71a11de5e hop=f3625515ea64233f
CREATE VIEW v AS SELECT l.child_id FROM item_links l
-- = Spj build=407549f35bcf660c refresh=84eb58e975a3f6c5 chunk-units=30e47db7e888eee6 units=705e9fd28e3050a5
CREATE VIEW v AS SELECT slug, kind_id FROM slugs
-- = Spj build=7cd0eed0316f86cb refresh=07e839ec14a45673 chunk-units=a601d3289eee97b5 units=ff41e6d6f5d8627a
-- src/engine/stream.rs
CREATE VIEW v_both AS SELECT i.id, k.name FROM items i JOIN kinds k ON k.id = i.kind_id GROUP BY i.id, k.name
-- = Grouped build=35d0773826fa1001 refresh=cea0498251244e9a chunk-units=4398628215ccb535 units=1e273e0426bd099f lookup=763e6a6ba7e83d5d hop=b61d8ac6523379c6
-- src/exec.rs
CREATE VIEW v AS SELECT l.parent_id, i.id, MAX(v1.val) AS a, MAX(v2.val) AS b FROM item_links l JOIN items i ON i.id = l.child_id JOIN item_values v2 ON v2.key_id = l.parent_id JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 7 GROUP BY l.parent_id, i.id
-- = Grouped build=5dade48ea91a84d5 refresh=a627c1f0fe3cdf2a chunk-units=90f363f843f0afcd partial=ce99c130159d9562 units=036ab3cbfc118f39 seed=689393309d946ac6
CREATE VIEW v AS SELECT l.parent_id, i.id, MAX(k1.val) AS a, MAX(k2.val) AS b FROM item_links l JOIN items i ON i.id = l.child_id JOIN item_values k1 ON k1.item_id = i.id AND k1.key_id = 7 JOIN item_values k2 ON k2.key_id = l.parent_id GROUP BY l.parent_id, i.id
-- = Grouped build=eb9e2a5d8a03e01a refresh=7a5c1c04cd4f86e8 chunk-units=490c8fca1356e197 partial=8d9dd55ef936197b units=043d8dca3711a6d6 seed=689393309d946ac6
CREATE VIEW v AS SELECT l.parent_id, i.id, MAX(v1.val) AS a, MAX(v2.val) AS b, MAX(v2.note) AS c FROM item_links l JOIN items i ON i.id = l.child_id JOIN item_values v2 ON v2.key_id = l.parent_id JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 7 GROUP BY l.parent_id, i.id
-- = Grouped build=09850fe80fd5f6e4 refresh=d1e8ee2ccede347f chunk-units=d1804eab948e0fe9 partial=18f42faf0f27b3d4 units=7fd5c8c8b20d2092 seed=689393309d946ac6
CREATE VIEW v AS SELECT i.id, i.kind_id, i.owner_id FROM items i
-- = Spj build=e22d30db1be70d83 refresh=5d69c3a73fe82572 chunk-units=aeaa0533a032bab7 units=b9dae941455c32f8
CREATE VIEW v AS SELECT i.id AS whatever, i.kind_id FROM items i
-- = Spj build=6a07316a35a8df92 refresh=466f1461ea0f2d61 chunk-units=aeaa0533a032bab7 units=b9dae941455c32f8
CREATE VIEW v AS SELECT i.id, i.kind_id FROM items i WHERE i.owner_id = 7
-- = Spj build=54949d2f16d3c589 refresh=4c912b135a433994 chunk-units=cdc2e8cb3c393fa3 units=45fdc7e19f2e4ff0
CREATE VIEW v AS SELECT o.oid, MAX(a.val) AS x FROM obj o JOIN obj_attr a ON a.oid = o.oid AND a.aid = 7 GROUP BY o.oid
-- = Grouped build=ed2d4f37162711cd refresh=9a16d2f93917d444 chunk-units=3af1c097a06970ee units=850c47eb43a64a40
CREATE VIEW v AS SELECT o.oid, MAX(a.val) AS whatever FROM obj o JOIN obj_attr a ON a.oid = o.oid AND a.aid = 7 GROUP BY o.oid
-- = Grouped build=fbcb6d1eb90b2f52 refresh=c7230ebdf3f6d49e chunk-units=ccd5cbce52e95bd9 units=e98b5344a98103b2
CREATE VIEW v AS SELECT a.oid, MAX(a.val) AS x FROM obj_attr a GROUP BY a.oid
-- = Grouped build=f104c67ecfedd7d3 refresh=d4340906bef0607a chunk-units=a91f2e6a16074afc units=666e890fe7f4c7ad
CREATE VIEW v AS SELECT c.oid, COUNT(*) AS n, MAX(a.val) AS x FROM link c JOIN obj_attr a ON a.oid = c.oid GROUP BY c.oid
-- = Grouped build=209c75bb1ca9ae2d refresh=0cf36e9d7bb0299c chunk-units=691f8acbceabdabf units=b1fe52be83429ed5
CREATE VIEW v AS SELECT c.oid, COUNT(*) AS n FROM link c GROUP BY c.oid
-- = Grouped build=594a99aea87d7a80 refresh=230ea80d4c1ce94f chunk-units=c37294717f58294d units=0536108fabc31d96
CREATE VIEW v AS SELECT g.gid, COUNT(*) AS n, MAX(t.w) AS x FROM grp g JOIN link c ON c.gid = g.gid JOIN obj o ON o.oid = c.gid LEFT JOIN note t ON t.oid = o.oid GROUP BY g.gid
-- = Grouped build=a25b6c9410d53c88 refresh=a06de8cf4e7da8d0 chunk-units=aa281a4622f4d531 units=30f4ae7bf6ef6751
CREATE VIEW v AS SELECT e.id, e.name, l.w FROM entities e JOIN links l ON l.entity_id = e.id
-- = Spj build=e2627bcdd0800f70 refresh=6f6d60d0f1edb8f8 chunk-units=7cf8ca221d679f52 units=a2f1a347911008ed
CREATE VIEW v AS SELECT e.id, e.s, l.w FROM entities e JOIN links l ON l.entity_id = e.id
-- = Spj build=cbe401b252679fe1 refresh=7abce84f3a52587d chunk-units=7cf8ca221d679f52 units=a2f1a347911008ed
CREATE VIEW v AS SELECT e.id, e.name, l.w FROM entities e JOIN links l ON l.entity_id = e.id WHERE e.s > 0
-- = Spj build=8fafe88fba01291c refresh=d2083c893c18cd02 chunk-units=c81b843bddc3c494 units=2481159ccab85fe4
CREATE VIEW v AS SELECT e.id, p.extra FROM entities e JOIN entities p ON p.id = e.id WHERE e.score > 0
-- = Spj build=2ed5fa4dbe2a322d refresh=9d9e1f837c21fcbd chunk-units=cd726db80ffb12ef units=3a3b9b81b37a9515
CREATE VIEW v AS SELECT i.qty, COUNT(*) AS n FROM items i WHERE i.qty > 0 GROUP BY i.qty
-- = Grouped build=6dcaa04b4ed3381a refresh=95658ec0530a8695 chunk-units=32930e724fbc1798 units=fa362a1bb410f35b
CREATE VIEW v AS SELECT e.id, e.score, e.s FROM entities e
-- = Spj build=432c4a6e2773cd42 refresh=ace1e1c431cd1d54 chunk-units=73693628c43c9bfc units=b948810efa0c11e2
CREATE VIEW v AS SELECT i.s, COUNT(*) AS n FROM items i GROUP BY i.s
-- = Grouped build=656b20e24b1aa68c refresh=b40b757793f3d13f chunk-units=5a47ff764741e0f7 units=b371abe1ea7e3522
-- src/meta.rs
CREATE VIEW item_totals AS SELECT owner_id, SUM(amount) AS total, COUNT(*) AS n FROM items GROUP BY owner_id
-- = Grouped build=ded7f00e4f5933bb refresh=8eb92b5b475c3501 chunk-units=447b023409c17780 units=fee4d4ad47b2b6e7
CREATE VIEW `v` AS -- note␊SELECT 1
-- = Full("no FROM clause") full=e004ebd5b5532a4b
-- src/mv.rs
CREATE TABLE ev (id INT PRIMARY KEY, g INT, ts TIMESTAMP, doc JSON, flag BIT(1))
CREATE VIEW v AS SELECT g, MAX(ts) AS mx, COUNT(*) AS n FROM ev GROUP BY g
-- = Grouped build=a03f3a591ede0420 refresh=e77c40e91b4efebc chunk-units=f7ff10021f576e18 units=be27b55f81bf58bd
CREATE VIEW v AS SELECT COUNT(*) AS n FROM ev GROUP BY ts
-- = Grouped build=2f60b947bb1888fb refresh=80ed736b134de65a chunk-units=a9168b29fe24c255 units=84940e5e07f2eb19 lookup=97b32ae9d8a34e08
CREATE VIEW v AS SELECT id, ts FROM ev
-- = Spj build=c22e2ef0892fcd4c refresh=2d66e85133c815cc chunk-units=f6b55ca0f561c7eb units=4b7ff06fc21b4680
CREATE VIEW v AS SELECT id, g+1 FROM ev
-- = Spj build=ebccc74a69745dc8 refresh=6b4916908c902f20 chunk-units=f6b55ca0f561c7eb units=4b7ff06fc21b4680
CREATE VIEW v AS SELECT id, g FROM ev WHERE g > 0
-- = Spj build=fa247d220d64c3a8 refresh=71d0bb1cefa0fdd9 chunk-units=8a8f20488ce0035d units=581795daa70e457c
CREATE VIEW v AS SELECT g, COUNT(*) AS n FROM ev GROUP BY g HAVING COUNT(*) > 2
-- = Grouped build=803c745d70a0a715 refresh=a0743b3ee5a7c0dd chunk-units=23689b40d5725268 units=59c5003d0662b700
CREATE VIEW v AS SELECT g AS k, COUNT(*) AS n FROM ev GROUP BY k
-- = Grouped build=b7976ba2fb976505 refresh=35a3a704996d9d19 chunk-units=3d4c9a41f214b993 units=b5c7eed2c5875bda
CREATE VIEW v AS SELECT ts, COUNT(*) AS n FROM ev GROUP BY ts
-- = Grouped build=45569846bc6f6c4f refresh=0f31a482203a7040 chunk-units=a5a24137f48c11f8 units=fa15f182d7ece949 lookup=97b32ae9d8a34e08
CREATE VIEW v AS SELECT doc, COUNT(*) AS n FROM items GROUP BY doc
-- = Grouped build=924bfcdfff2d96e6 refresh=67d1ad16a5ae9d91 chunk-units=e94d9808249fc2c9 units=3b3ec257f85cb742 lookup=6f8ad4e8be62a34d
CREATE VIEW v AS SELECT COUNT(*) AS n FROM ev
-- = Global build=77cd1b3f9d2851df
CREATE VIEW v AS SELECT id, g FROM ev ORDER BY g LIMIT 5
-- = Global build=65280ff07ad0007c
CREATE VIEW v AS SELECT id, g FROM ev
-- = Spj build=c4c6e999330df3f6 refresh=47b8f5d1a124e59e chunk-units=f6b55ca0f561c7eb units=4b7ff06fc21b4680
CREATE VIEW v AS SELECT g, COUNT(*) AS n FROM ev WHERE g > 0 GROUP BY g HAVING COUNT(*) > 2
-- = Grouped build=30fe805273a8fbef refresh=cc974a516103b435 chunk-units=592e5d1e4c707f18 units=a87c1ed009ff94f9
-- src/plan_swap.rs
CREATE VIEW v AS SELECT grp, COUNT(*) AS n FROM items GROUP BY grp
-- = Grouped build=89dbfadcc18ff783 refresh=d35d550649243e59 chunk-units=229a31f529e9f1c2 units=60800f286c3e46fb
CREATE VIEW v AS SELECT i.id, i.status, l.tag FROM items i JOIN links l ON l.item_id = i.id
-- = Spj build=c50a04cfbca74895 refresh=3f00c34d142f11f4 chunk-units=094e9e19016fbf5d units=6a36f17688a7c342 seed=d3a43e4aa1675a5d
CREATE VIEW v AS SELECT l.tag, COUNT(*) AS n FROM links l JOIN items i ON i.id = l.item_id WHERE i.status = 'new' GROUP BY l.tag
-- = Grouped build=949f4d94e0538639 refresh=c5ffe07887ec1eac chunk-units=e44aaddcddea0e6c units=edf0a982226a6b0b lookup=d918a4ec14a78e67 hop=c1a886f110a93efc seed=e7747464d29e1c08
-- src/scale_check.rs
CREATE VIEW v AS SELECT id, kind_id FROM items
-- = Spj build=87483232ac21e1d7 refresh=83d5b92eee4e4316 chunk-units=3277b33a78f62469 units=b1355ed87f02b2de
-- tests/chaos.rs
CREATE TABLE b_side (id INT PRIMARY KEY, v INT NOT NULL)
CREATE VIEW v AS SELECT id, v FROM b_side
-- = Spj build=785e2baedf23055d refresh=964cdd86e5fff18d chunk-units=32d81d1550332626 units=e7ae876675c3b483
CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(30) NOT NULL)
CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT NOT NULL, status VARCHAR(10) NOT NULL)
CREATE VIEW v AS SELECT c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id GROUP BY c.name
-- = Grouped build=57fed925606c1f3c refresh=d087c85c25e3df1e chunk-units=8dbb326e613b57d1 units=f689b1eccee047b0 lookup=87216393d64a453b hop=61b44810cd1705b2
CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(32) NOT NULL)
CREATE TABLE items (ent INT NOT NULL, seq INT NOT NULL, tag VARCHAR(48) NOT NULL, qty INT NOT NULL, PRIMARY KEY (ent, seq), KEY (ent), CONSTRAINT fk_items_ent FOREIGN KEY (ent) REFERENCES entities (id) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE VIEW v AS SELECT i.seq, CONCAT(i.tag, '#', i.qty) AS what, e.name FROM items i LEFT JOIN entities e ON e.id = i.ent AND e.name <> 'zz'
-- = Spj build=8c7865489b48ee07 refresh=a36e4775c3c2d6dc chunk-units=83b34c17368b3dde units=93c5d4c1fb687db4 keys=c095c0c54e79b211 hop=50ff1ed69bbbcc32 seed=4254757189cb8bb7
CREATE VIEW v AS SELECT i.seq * 2 AS doubled, UPPER(i.tag) AS tag_up, e.name FROM items i LEFT JOIN entities e ON e.id = i.ent AND e.name <> 'zz'
-- = Spj build=538053520f341999 refresh=c52c9533d30498f0 chunk-units=83b34c17368b3dde units=93c5d4c1fb687db4 keys=c095c0c54e79b211 hop=50ff1ed69bbbcc32 seed=4254757189cb8bb7
CREATE VIEW v AS SELECT i.qty, i.seq, CONCAT(e.name, '/', i.tag) AS who FROM items i LEFT JOIN entities e ON e.id = i.ent AND e.name <> 'zz'
-- = Spj build=eec123922ec8dea2 refresh=16da44189fd21c14 chunk-units=83b34c17368b3dde units=93c5d4c1fb687db4 keys=c095c0c54e79b211 hop=50ff1ed69bbbcc32 seed=4254757189cb8bb7
CREATE VIEW v AS SELECT i.ent AS ent, i.seq, i.tag FROM items i LEFT JOIN entities e ON e.id = i.ent AND e.name <> 'zz'
-- = Spj build=fef68805e6a733b9 refresh=0c31f57073057ff8 chunk-units=83b34c17368b3dde units=93c5d4c1fb687db4 keys=c095c0c54e79b211 hop=50ff1ed69bbbcc32 seed=4254757189cb8bb7
CREATE VIEW v AS SELECT ent, seq, tag FROM items
-- = Spj build=56e81527a5511d70 refresh=78bc17f5e400485b chunk-units=8b406bd0ffb073b1 units=e0e684efc6d24f7b seed=4254757189cb8bb7
-- tests/common/benchwork.rs
CREATE TABLE entities (id BIGINT PRIMARY KEY, name VARCHAR(24) NOT NULL, region VARCHAR(6) NOT NULL, score INT NOT NULL DEFAULT 0)
CREATE TABLE items (id BIGINT PRIMARY KEY, entity_id BIGINT NOT NULL, cat VARCHAR(4) NOT NULL, price DECIMAL(10,2) NOT NULL, qty INT NOT NULL, note VARCHAR(24) NULL, CONSTRAINT fk_items_entity FOREIGN KEY (entity_id) REFERENCES entities (id) ON DELETE CASCADE)
CREATE VIEW v AS SELECT id, cat, price, qty FROM items WHERE price > 10
-- = Spj build=71a86892acaa86a9 refresh=21cbd5f2aba530f9 chunk-units=e2880b1833de58b9 units=273feee0f5156c14 seed=b57c3fe67251da03
CREATE TABLE links (id BIGINT PRIMARY KEY, entity_id BIGINT NOT NULL, item_id BIGINT NOT NULL, kind VARCHAR(6) NOT NULL, CONSTRAINT fk_links_entity FOREIGN KEY (entity_id) REFERENCES entities (id) ON DELETE CASCADE, CONSTRAINT fk_links_item FOREIGN KEY (item_id) REFERENCES items (id) ON DELETE CASCADE)
CREATE VIEW v AS SELECT e.id AS eid, e.region AS region, i.id AS iid, i.cat AS cat, i.price AS price, l.kind AS kind FROM entities e JOIN links l ON l.entity_id = e.id JOIN items i ON i.id = l.item_id
-- = Spj build=51d4049e28689336 refresh=2c23d45681d2ae03 chunk-units=f20ab39e9b4c52eb units=026d6939c89e6bf1 keys=d46765ca07304b07 hop=ccfadbb0925cb4a8 seed=f859434db3162be6
CREATE VIEW v AS SELECT cat, COUNT(*) AS n, SUM(qty) AS qty_sum, SUM(price) AS price_sum FROM items GROUP BY cat
-- = Grouped build=d079d2cbd5cf7e00 refresh=a4849bb265e31898 chunk-units=38986198717f93d3 units=671485673bb83ded seed=081d881c4b7fc19d
CREATE VIEW v AS SELECT COUNT(*) AS n, SUM(qty) AS qty_sum, MAX(price) AS price_max FROM items
-- = Global build=9504d0ef15037bcb
CREATE VIEW v AS SELECT id, cat, price, qty FROM items WHERE qty > 100
-- = Spj build=16b61747281c1f86 refresh=95762f67920d474e chunk-units=2a3953f4a4be94d5 units=d789fdf0481dbc31 seed=b6e9a866e5c0be22
CREATE VIEW v AS SELECT id, cat, price FROM items WHERE cat IN ('c0','c1') UNION ALL SELECT id, cat, price FROM items WHERE cat IN ('c2','c3')
-- = Full("set operation (UNION/INTERSECT/EXCEPT)") full=26b96539684f24e7
-- tests/common/recovery.rs
CREATE TABLE items (id BIGINT PRIMARY KEY, entity_id BIGINT NOT NULL, qty INT NOT NULL, price DECIMAL(10,2) NOT NULL)
CREATE VIEW v AS SELECT id, qty, price FROM items WHERE qty > 10
-- = Spj build=7ec74a8214773063 refresh=39e973bb415d07fb chunk-units=a51ffa52c918c16b units=311930462efed670
CREATE TABLE entities (id BIGINT PRIMARY KEY, name VARCHAR(32) NOT NULL, region VARCHAR(16) NOT NULL)
CREATE TABLE links (id BIGINT PRIMARY KEY, item_id BIGINT NOT NULL, tag VARCHAR(16) NOT NULL)
CREATE VIEW v AS SELECT i.id AS id, e.name AS name, l.tag AS tag, i.price AS price FROM items i JOIN entities e ON e.id = i.entity_id JOIN links l ON l.item_id = i.id
-- = Spj build=abc1124224322fc8 refresh=0078c3475a793ca2 chunk-units=f2c26e36d4920eab units=9c5403d3107ec89d keys=219fa7ee3489d1f5 hop=234de209f875e827
CREATE VIEW v AS SELECT e.region AS region, COUNT(*) AS n, SUM(i.price) AS total FROM items i JOIN entities e ON e.id = i.entity_id GROUP BY e.region
-- = Grouped build=f1c89572807c5ade refresh=5e72361933d8bbac chunk-units=3dba0582c373a8e7 units=468008744e1355eb lookup=1eebe34c032634fa hop=ccb232b410ade59b
-- tests/common/soakwork.rs
CREATE TABLE entities ( id INT NOT NULL PRIMARY KEY, grp INT NOT NULL, kind VARCHAR(16) NULL, amount DECIMAL(10,2) NULL, state VARCHAR(12) NULL, weight DOUBLE NULL, created_at DATETIME(6) NOT NULL, note VARCHAR(255) NULL, meta JSON NULL, spare_at TIMESTAMP(3) NULL DEFAULT NULL, KEY k_grp (grp) )
CREATE VIEW v AS SELECT id, grp, kind, amount, state, weight, created_at FROM entities WHERE state IN ('new','open')
-- = Spj build=88bb6905a77a1090 refresh=663a197c1e5ff0ab chunk-units=30489b82e8aeb194 units=6bdad83a2803b18a
CREATE VIEW v AS SELECT id, UPPER(kind) AS ukind, CONCAT(kind, '-', COALESCE(state, '-')) AS slug,␊                    COALESCE(amount, 0) * 2 AS dbl_amount, ROUND(weight, 2) AS w2,␊                    JSON_UNQUOTE(JSON_EXTRACT(meta, '$.lang')) AS lang,␊                    YEAR(created_at) AS yr, DATE(created_at) AS day␊             FROM entities WHERE grp >= 0
-- = Spj build=a3c1ec16521daa77 refresh=a3c6b49257c0e9d6 chunk-units=e02df6516d59c599 units=6b8340dedd20fa15
CREATE TABLE items ( id BIGINT NOT NULL PRIMARY KEY, entity_id INT NULL, grp INT NOT NULL, qty INT NOT NULL, price DECIMAL(10,2) NOT NULL, label VARCHAR(24) NULL, KEY k_entity (entity_id) )
CREATE VIEW v AS SELECT id, entity_id, grp, qty, price FROM items WHERE qty > 0
-- = Spj build=1b11352133204789 refresh=47cdc7b4c7346825 chunk-units=9ec9a8916a4dbd4d units=39bdce2c9a6c0d1f
CREATE TABLE tags ( item_id INT NOT NULL, tag VARCHAR(24) NOT NULL, n INT NOT NULL, PRIMARY KEY (item_id, tag) )
CREATE VIEW v AS SELECT t.item_id, t.tag, t.n, i.qty, i.price␊             FROM tags t JOIN items i ON i.id = t.item_id
-- = Spj build=48f3ca106952c9f0 refresh=510e837331e42c88 chunk-units=58be2bdf0f2717b0 units=a6fd747beed305c3 keys=e6a7de3a06e1cc0f hop=974c5bab6d24ae51
CREATE TABLE `groups` ( id INT NOT NULL PRIMARY KEY, region VARCHAR(8) NOT NULL, rate DECIMAL(5,3) NOT NULL )
CREATE VIEW v AS SELECT i.id, i.qty, e.kind AS e_kind, g.rate␊             FROM items i JOIN entities e ON e.id = i.entity_id JOIN `groups` g ON g.id = e.grp␊             WHERE i.qty > 0
-- = Spj build=57fefc6172aec5da refresh=6051e33fa24f73bf chunk-units=1e75abeb582f341a units=18867f6bb299a589 keys=c05b43ddfd8d6df8 hop=aa296a86cb8d9919
CREATE VIEW v AS SELECT i.id AS item, t.tag, e.kind AS e_kind, g.rate, i.qty * i.price AS amount␊             FROM items i␊             JOIN tags t ON t.item_id = i.id␊             JOIN entities e ON e.id = i.entity_id␊             JOIN `groups` g ON g.id = e.grp
-- = Spj build=5662f67826253482 refresh=cc3b85d426e71295 chunk-units=1fa679b24589e798 units=1e6342d9caa9db94 keys=00677d76bda1d8c4 hop=aa296a86cb8d9919
CREATE VIEW v AS SELECT i.id, i.qty, e.kind AS e_kind, e.state AS e_state, g.rate␊             FROM items i␊             LEFT JOIN entities e ON e.id = i.entity_id␊             LEFT JOIN `groups` g ON g.id = e.grp
-- = Spj build=77139a0add3b59b4 refresh=a8deb18a04ab854b chunk-units=09f089f9e5757e95 units=d052461df725fe88 keys=eb1a889f1fc6f63c hop=234de209f875e827
CREATE VIEW v AS SELECT i.id, i.price, t.tag, t.n FROM items i LEFT JOIN tags t ON t.item_id = i.id
-- = Spj build=73c89c795ca4d404 refresh=734b41859f5527ba chunk-units=cdf22ffeae94abca units=4a9715aba49a1af5
CREATE TABLE links ( src_id INT NOT NULL, dst_id INT NOT NULL, seq INT NOT NULL, kind VARCHAR(16) NOT NULL, PRIMARY KEY (src_id, dst_id, seq), KEY k_dst (dst_id) )
CREATE VIEW v AS SELECT a.id AS src, b.id AS dst, a.grp AS src_grp, b.state AS dst_state,␊                    a.weight AS src_weight␊             FROM entities a JOIN links l ON l.src_id = a.id JOIN entities b ON b.id = l.dst_id
-- = Spj build=9052b9d088b0d68c refresh=092d00e009a18583 chunk-units=0174f9da6da3e652 units=21e59e9e375ee4b4 keys=9c5720f8c645bb32 hop=126d7e2fe47479f2
CREATE VIEW v AS SELECT a.id AS a_id, b.id AS b_id, c.id AS c_id, a.kind AS a_kind, c.state AS c_state␊             FROM entities a␊             JOIN links l1 ON l1.src_id = a.id␊             JOIN entities b ON b.id = l1.dst_id␊             JOIN links l2 ON l2.src_id = b.id␊             JOIN entities c ON c.id = l2.dst_id␊             WHERE a.id <> c.id
-- = Spj build=2a9f4efc0fe998cf refresh=c18f601a40f35577 chunk-units=053630d6ba785ccd units=b088b578e2112984 keys=088c7aaf7e22a8f3 hop=16a5c383af22be40
CREATE TABLE sets ( id INT NOT NULL PRIMARY KEY, name VARCHAR(30) NOT NULL ) ENGINE=InnoDB
CREATE TABLE sets_items ( id BIGINT NOT NULL PRIMARY KEY, set_id INT NULL, label VARCHAR(30) NOT NULL, KEY k_set (set_id), CONSTRAINT fk_sets_items_set FOREIGN KEY (set_id) REFERENCES sets (id) ON DELETE CASCADE ON UPDATE CASCADE ) ENGINE=InnoDB
CREATE TABLE sets_parts ( item_id BIGINT NOT NULL, seq INT NOT NULL, qty INT NOT NULL, PRIMARY KEY (item_id, seq), CONSTRAINT fk_sets_parts_item FOREIGN KEY (item_id) REFERENCES sets_items (id) ON DELETE CASCADE ) ENGINE=InnoDB
CREATE VIEW v AS SELECT p.item_id, p.seq, p.qty, si.set_id, s.name AS set_name␊             FROM sets_parts p JOIN sets_items si ON si.id = p.item_id JOIN sets s ON s.id = si.set_id
-- = Spj build=93db1ce4b4ae821b refresh=8cddecb74be27d72 chunk-units=6675d5aa09019326 units=b51fe40590734c31 keys=243db80361c3625d hop=ff0398c793760816
CREATE VIEW v AS SELECT si.id, si.set_id, si.label, s.name AS set_name␊             FROM sets_items si JOIN sets s ON s.id = si.set_id
-- = Spj build=75457655b5cc97f1 refresh=a77cd1acb4c787b9 chunk-units=cc98f2581a3586bd units=5c6055e08b0c264b keys=d0e4d7f35c28ce7d hop=0b02b944d60d5619
CREATE VIEW v AS SELECT set_id, COUNT(*) AS n FROM sets_items GROUP BY set_id
-- = Grouped build=65ee391889b50599 refresh=5b80e5c1f527d9b0 chunk-units=5c32c5d2f5077eb3 units=4d4ff09b0861795e
CREATE VIEW v AS SELECT id, set_id, label FROM sets_items WHERE id > 0
-- = Spj build=2cf47d5508ad391a refresh=898d385d3e878c12 chunk-units=81ddb67d5c419c1d units=9b18e3a7f9dd7180 seed=a5973fe8129c472e
CREATE TABLE sets_notes ( id INT NOT NULL PRIMARY KEY, set_id INT NULL, body VARCHAR(40) NOT NULL, KEY k_note_set (set_id), CONSTRAINT fk_sets_notes_set FOREIGN KEY (set_id) REFERENCES sets (id) ON DELETE SET NULL ) ENGINE=InnoDB
CREATE VIEW v AS SELECT id, set_id, body FROM sets_notes
-- = Spj build=31afa6a0b8120363 refresh=fe2d6efd5cf5c33f chunk-units=7e5a1a2e1604071f units=6fc48ae5d9e6b460 seed=99a96e64443bcef6
CREATE TABLE entity_refs ( entity_id INT NOT NULL, seq INT NOT NULL, city VARCHAR(30) NOT NULL, PRIMARY KEY (entity_id, seq), CONSTRAINT fk_entity_refs_entity FOREIGN KEY (entity_id) REFERENCES entities (id) ON DELETE CASCADE ) ENGINE=InnoDB
CREATE VIEW v AS SELECT city, COUNT(*) AS n FROM entity_refs GROUP BY city
-- = Grouped build=dccbd0079a8f8781 refresh=8cf2e9008e521c7b chunk-units=fa5c53da367bdfe7 units=1ed00a64c66aacff seed=f7b5c3c28d20c98b
CREATE VIEW v AS SELECT item_id, seq, qty FROM sets_parts WHERE qty >= 0
-- = Spj build=672a68f80ff785cf refresh=624c70101e54f616 chunk-units=7372c049a3154d8d units=5ec9c6b0817921a3 seed=d7b9d5cd7a1c6f9e
CREATE VIEW v AS SELECT i.entity_id, e.grp, COUNT(*) AS n, SUM(i.qty * i.price) AS revenue,␊                    MIN(g.rate) AS min_rate, MAX(g.rate) AS max_rate, AVG(i.qty) AS avg_qty␊             FROM items i␊             LEFT JOIN entities e ON e.id = i.entity_id␊             LEFT JOIN `groups` g ON g.id = e.grp␊             GROUP BY i.entity_id, e.grp␊             HAVING COUNT(*) > 1
-- = Grouped build=4d63c76c07a49293 refresh=c05b4aac1dcc7dc9 chunk-units=8896a3b6cf16b14c units=2000a544443f11f8 lookup=5f54de39d2219bae
CREATE TABLE events ( entity_id INT NULL, kind VARCHAR(20) NOT NULL, amount DECIMAL(10,2) NULL, happened_at DATETIME NOT NULL )
CREATE VIEW v AS SELECT kind, entity_id, COUNT(*) AS n, SUM(amount) AS total␊             FROM events GROUP BY kind, entity_id
-- = Grouped build=3a6e8dc950110cd6 refresh=f457cc916a8b5cc0 chunk-units=e76b7afe11556da3 units=7c31c369898627a1
CREATE VIEW v AS SELECT DISTINCT src_id, kind FROM links
-- = Grouped build=c712c60648223f07 refresh=50f2b6d178a85dac chunk-units=19278360d4e0a5c4 units=12e1b69c31949633
CREATE VIEW v AS SELECT id, qty, price FROM items WHERE qty > 0 ORDER BY price DESC, id LIMIT 5
-- = Global build=15e2ed12696a607c
CREATE VIEW v AS SELECT e.id, e.kind FROM entities e␊             WHERE e.id IN (SELECT i.entity_id FROM items i JOIN tags t ON t.item_id = i.id WHERE i.qty > 3)
-- = Spj build=e82b1210db83a417 refresh=14969ee5400fc8cb chunk-units=e8ebc060204750b1 units=258fb2377785b67e lookup=d23b1b002ffe964f
CREATE VIEW v AS SELECT 'e' AS src, id, kind AS val FROM entities WHERE grp > 0␊             UNION SELECT 's', id, name FROM sets
-- = Full("set operation (UNION/INTERSECT/EXCEPT)") full=7ea18d666f41df9b
CREATE VIEW v AS SELECT COUNT(*) AS n, SUM(amount) AS total, MIN(grp) AS min_grp, MAX(weight) AS max_weight␊             FROM entities
-- = Global build=395069363bf1929a
CREATE VIEW v AS SELECT COUNT(*) AS n, SUM(i.qty * i.price) AS gross, MAX(e.weight) AS max_weight␊             FROM items i JOIN entities e ON e.id = i.entity_id
-- = Global build=aa2b640282829bc6
-- tests/common/typed.rs
CREATE TABLE t_types ( id BIGINT UNSIGNED NOT NULL PRIMARY KEY, u64 BIGINT UNSIGNED NULL, i64 BIGINT NULL, i32 INT NULL, u8 TINYINT UNSIGNED NULL, i8 TINYINT NULL, m24 MEDIUMINT NULL, d DECIMAL(20,6) NULL, dbig DECIMAL(65,30) NULL, f DOUBLE NULL, e ENUM('a','b','c','ö') NULL, s SET('x','y','z') NULL, dt DATETIME(6) NULL, ts TIMESTAMP(6) NULL DEFAULT NULL, dte DATE NULL, tm TIME(3) NULL, yr YEAR NULL, j JSON NULL, ci VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL, cs VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL, emoji VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL, ch CHAR(5) NULL, bin VARBINARY(16) NULL, blb BLOB NULL, txt TEXT NULL, bt BIT(8) NULL, KEY k_ci (ci), KEY k_u64 (u64) )
CREATE VIEW v AS SELECT id, u64, i64, i32, u8, i8, d, f, e, s, dt, ts, j, ci, cs, emoji, ch, bin FROM t_types
-- = Spj build=7cf21bc9458bd945 refresh=e5c34e0856c4a1a2 chunk-units=06cb979e63a82062 units=c93c082bbd00f7d8
CREATE VIEW v AS SELECT id, m24, dbig, dte, tm, yr, blb, txt, bt FROM t_types
-- = Spj build=17e525c9843eed3d refresh=0a594f08d9b83d99 chunk-units=06cb979e63a82062 units=c93c082bbd00f7d8
CREATE VIEW v AS SELECT id, u64, d, e, s, ts FROM t_types␊             WHERE u64 > 9223372036854775807 OR d < 0 OR e = 'b' OR FIND_IN_SET('y', s) > 0␊                OR ts >= '2021-06-01 12:00:00.500000' OR JSON_EXTRACT(j, '$.k') = 1 OR emoji = '😀'
-- = Spj build=11165da6f5616d3c refresh=ef0df5e8dfb5e397 chunk-units=a0e3ef79c243d449 units=f30cc748ed66fe5e
CREATE VIEW v AS SELECT e, COUNT(*) AS n, SUM(d) AS sd, MIN(dt) AS min_dt, MAX(ts) AS max_ts FROM t_types GROUP BY e
-- = Grouped build=f32aa12bedb39b12 refresh=ec5f475d092c8cb1 chunk-units=7076bd983c805e76 units=ee7551af484acf8e
CREATE VIEW v AS SELECT s, COUNT(*) AS n, MAX(u64) AS max_u64 FROM t_types GROUP BY s
-- = Grouped build=9b1fe2c8c866a5ce refresh=a9ee1db96d68c054 chunk-units=086c31eeaa55cee7 units=acdcea124c4b4b83
CREATE VIEW v AS SELECT UPPER(ci) AS k, COUNT(*) AS n, SUM(i32) AS si FROM t_types GROUP BY ci
-- = Grouped build=412d54c6a49d06ac refresh=6365ceccc6b7f176 chunk-units=ec38be226f30d615 units=59bedbd6a2eaa582
CREATE VIEW v AS SELECT LOWER(ci) AS k, COUNT(*) AS n FROM t_types GROUP BY LOWER(ci)
-- = Grouped build=502915ef3a37c053 refresh=3afff656c4680f32 chunk-units=e88e4ba179ad4d6a units=9b0553d9cc674e41 lookup=7243b9d6d65666a3
CREATE VIEW v AS SELECT dt, COUNT(*) AS n, SUM(i64) AS s FROM t_types GROUP BY dt
-- = Grouped build=9b4c219c3ebb57ea refresh=621a9cabd0184343 chunk-units=d1f413e9d39c841b units=c79121d67fbde312
CREATE VIEW v AS SELECT ts, COUNT(*) AS n FROM t_types GROUP BY ts
-- = Grouped build=d2a1021dcfdd7586 refresh=6ba2befc12e1266a chunk-units=628f8d6a78cd1048 units=b21ba8f29c07959c lookup=a5a0dbc8c1c30103
CREATE VIEW v AS SELECT d, COUNT(*) AS n, MIN(i8) AS min_i8, MAX(i8) AS max_i8 FROM t_types GROUP BY d
-- = Grouped build=06445edcc67b7e85 refresh=7931500f246262bb chunk-units=12ae306c7f13565e units=4017071ee4571d2e
CREATE VIEW v AS SELECT u64, COUNT(*) AS n, SUM(u8) AS su8 FROM t_types GROUP BY u64
-- = Grouped build=c6332ab0b2ca7300 refresh=a95c88299fd2dd91 chunk-units=34617b92ef5645e3 units=9aa32b3106b32fa1
CREATE VIEW v AS SELECT emoji, COUNT(*) AS n FROM t_types GROUP BY emoji
-- = Grouped build=b33c1bfd6509c729 refresh=566a9887a111ee8b chunk-units=d2a81a686b40bdd6 units=77e4e6236f010a87
CREATE VIEW v AS SELECT bin, COUNT(*) AS n FROM t_types GROUP BY bin
-- = Grouped build=90022944d452cc23 refresh=695bd16f7c3e22ef chunk-units=c56cb1b9b0d0a4e5 units=aa8d2397066ae8be
CREATE VIEW v AS SELECT i64, i8, COUNT(*) AS n FROM t_types GROUP BY i64, i8
-- = Grouped build=9e5fbd87158e7316 refresh=4d15ee7d70c35206 chunk-units=4b8197c4dc17f92d units=dbb15476fd2397de
CREATE VIEW v AS SELECT JSON_UNQUOTE(JSON_EXTRACT(j, '$.k')) AS jk, COUNT(*) AS n FROM t_types GROUP BY jk
-- = Grouped build=93efeea9ea9427a5 refresh=158b2891e7d4d264 chunk-units=db7960cd1b981088 units=88ab1f8ab6016f12 lookup=ee87b5ed344bd113
CREATE TABLE t_ref ( id INT NOT NULL PRIMARY KEY, u64 BIGINT UNSIGNED NULL, d DECIMAL(20,6) NULL, ci VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL, dt DATETIME(6) NULL, e ENUM('a','b','c','ö') NULL, bin VARBINARY(16) NULL, label VARCHAR(40) NOT NULL, KEY k_u64 (u64), KEY k_ci (ci) )
CREATE VIEW v AS SELECT t.id, t.u64, r.id AS rid, r.label FROM t_types t JOIN t_ref r ON r.u64 = t.u64
-- = Spj build=bca8dc376dd732e7 refresh=36819bac33d59656 chunk-units=0094c1e6193251c9 units=5fe65f43b911ac15 keys=7414e58b55b95d24 hop=664f800502f4e6e4
CREATE VIEW v AS SELECT t.id, t.ci, r.id AS rid, r.ci AS rci FROM t_types t JOIN t_ref r ON r.ci = t.ci
-- = Spj build=cd08a12e95d750ea refresh=9c096f97b7cb4924 chunk-units=a62ff86d817d3f5d units=51086d3f95fe1d29 keys=bad0d99d427609e0 hop=2c0e614dfa1df9f7
CREATE VIEW v AS SELECT t.id, r.id AS rid, t.d, t.dt FROM t_types t JOIN t_ref r ON r.d = t.d AND r.dt = t.dt
-- = Spj build=2226ce12e31c18ac refresh=2fd9475b76192150 chunk-units=2222cd60fd63da98 units=3688a54f6ee05818 keys=3333994ac0ddda20 hop=490559b020f55029
CREATE VIEW v AS SELECT r.id, r.label, t.id AS tid FROM t_ref r LEFT JOIN t_types t ON t.e = r.e AND t.bin = r.bin
-- = Spj build=1d42b5b261c0054e refresh=a20d254768408e9e chunk-units=5848ea3c739c0d74 units=932d0e2d9dacdfc7 keys=11fcfcad4fdee3b8 hop=9784f32ef4e57e3c
CREATE VIEW v AS SELECT r.label, COUNT(*) AS n, SUM(t.d) AS sd, MAX(t.u64) AS mu FROM t_types t JOIN t_ref r ON r.ci = t.ci GROUP BY r.label
-- = Grouped build=bd8a17001a3f5c89 refresh=230dba294124b471 chunk-units=660318f8d161455b units=1c4a196bb9f57bc2 lookup=3c7605ada6710192 hop=49f6004a9efc511a
CREATE TABLE t_ckey ( k1 VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL, k2 DATETIME(6) NOT NULL, k3 BIGINT UNSIGNED NOT NULL, v INT NULL, PRIMARY KEY (k1, k2, k3) )
CREATE VIEW v AS SELECT k1, k2, k3, v FROM t_ckey WHERE v IS NULL OR v >= 0
-- = Spj build=12be34be9b68a6fa refresh=5a5e05004f7e57f2 chunk-units=10c5683a30cb29e8 units=8b20bd6e545e2dba
CREATE VIEW v AS SELECT k2, COUNT(*) AS n, MAX(k3) AS mk3, SUM(v) AS sv FROM t_ckey GROUP BY k2
-- = Grouped build=3d338c9dd8c35d2a refresh=29ed6516825760d4 chunk-units=94d71c9dbae7eabf units=e53b8638d0dec76c
-- tests/common/workload.rs
CREATE TABLE orders ( id BIGINT NOT NULL PRIMARY KEY, customer_id INT NULL, status ENUM('new','paid','shipped','cancelled','refunded') NOT NULL DEFAULT 'new', created_at DATETIME(6) NOT NULL, shipped_at TIMESTAMP(6) NULL DEFAULT NULL, note VARCHAR(255) NULL, KEY k_customer (customer_id) )
CREATE VIEW v AS SELECT id, customer_id, created_at, status FROM orders WHERE status IN ('paid','shipped')
-- = Spj build=377918530127a001 refresh=09918157f656076e chunk-units=4b951db631d10217 units=d6a38366db0215cb
CREATE TABLE customers ( id INT NOT NULL PRIMARY KEY, region_id INT NULL, referrer_id INT NULL, name VARCHAR(64) NOT NULL, email VARCHAR(128) NULL, tier ENUM('bronze','silver','gold','platinum') NULL, flags SET('vip','newsletter','blocked','test') NOT NULL DEFAULT '', credit DECIMAL(12,2) NULL, birth DATE NULL, meta JSON NULL, signup_ts TIMESTAMP(6) NULL DEFAULT NULL, last_seen_at DATETIME(6) NULL, KEY k_region (region_id), KEY k_referrer (referrer_id) )
CREATE VIEW v AS SELECT id, UPPER(name) AS uname, CONCAT(name, ' <', COALESCE(email, '-'), '>') AS contact,␊                    COALESCE(credit, 0) * 2 AS dbl_credit, tier, FIND_IN_SET('vip', flags) > 0 AS is_vip,␊                    JSON_UNQUOTE(JSON_EXTRACT(meta, '$.lang')) AS lang, YEAR(birth) AS birth_year, signup_ts␊             FROM customers WHERE FIND_IN_SET('blocked', flags) = 0
-- = Spj build=1a1d2e79485f4a5b refresh=14f892cd986528ea chunk-units=9343b342ffcb35de units=539fa3d7b38adf0d
CREATE TABLE order_items ( order_id BIGINT NOT NULL, line_no INT NOT NULL, product_id INT NOT NULL, qty INT NOT NULL, price DECIMAL(10,2) NOT NULL, discount DECIMAL(5,2) NULL, PRIMARY KEY (order_id, line_no), KEY k_product (product_id) )
CREATE TABLE products ( id INT NOT NULL PRIMARY KEY, sku VARCHAR(32) NOT NULL, name VARCHAR(100) NOT NULL, category VARCHAR(32) NULL, price DECIMAL(10,2) NOT NULL, weight DOUBLE NULL, stock INT UNSIGNED NOT NULL DEFAULT 0, active TINYINT(1) NOT NULL DEFAULT 1, updated_at TIMESTAMP(3) NULL DEFAULT NULL )
CREATE VIEW v AS SELECT i.order_id, i.line_no, i.qty, i.price, p.sku, p.name AS product␊             FROM order_items i JOIN products p ON p.id = i.product_id
-- = Spj build=1a89745cac735c95 refresh=c3ddb23ce0acc114 chunk-units=02fe2fc1f9cee461 units=647515f79440d08a keys=fe86e4817716a93f hop=dc25ed0479e3b03f
CREATE TABLE regions ( id INT NOT NULL PRIMARY KEY, name VARCHAR(40) NULL, country CHAR(2) NOT NULL DEFAULT 'US', tax_rate DECIMAL(5,3) NOT NULL DEFAULT 0.000, notes TEXT NULL )
CREATE VIEW v AS SELECT o.id, o.status, c.name AS customer, c.tier, r.name AS region␊             FROM orders o JOIN customers c ON c.id = o.customer_id JOIN regions r ON r.id = c.region_id
-- = Spj build=645b5bd83065f320 refresh=8d3d9770dd393e08 chunk-units=674f3edb7cbd4ef4 units=6e3519300f52a870 keys=43fd99004219611d hop=3fb7745880fdcd77
CREATE VIEW v AS SELECT i.order_id, i.line_no, c.name AS customer, p.sku, i.qty * i.price AS amount, o.status␊             FROM order_items i␊             JOIN orders o ON o.id = i.order_id␊             JOIN customers c ON c.id = o.customer_id␊             JOIN products p ON p.id = i.product_id␊             WHERE i.qty > 0
-- = Spj build=af9703984c65982a refresh=944b7e27a2fcfc2d chunk-units=c31a214c03794e73 units=e746293251268fc6 keys=4b09e9ef794edd19 hop=25aebcf832085bac
CREATE TABLE payments ( id BIGINT NOT NULL PRIMARY KEY, order_id BIGINT NULL, method ENUM('card','paypal','wire','cash') NOT NULL, amount DECIMAL(12,2) NOT NULL, status VARCHAR(16) NOT NULL DEFAULT 'ok', paid_at TIMESTAMP(6) NULL DEFAULT NULL, KEY k_order (order_id) )
CREATE VIEW v AS SELECT o.id, o.status, pay.id AS payment_id, pay.amount, c.name AS customer, r.name AS region␊             FROM orders o␊             LEFT JOIN payments pay ON pay.order_id = o.id␊             LEFT JOIN customers c ON c.id = o.customer_id␊             LEFT JOIN regions r ON r.id = c.region_id
-- = Spj build=0857daa29c7e549b refresh=d4830c60479f0920 chunk-units=d3b6015301a15f40 units=889fcb249427412f keys=890d43029eac59e1 hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT c.id, c.name, r.name AS region, r.tax_rate␊             FROM customers c LEFT JOIN regions r ON r.id = c.region_id
-- = Spj build=7d9709129b479c2e refresh=4eb4280f436ee989 chunk-units=d34c0b2e6f6e368c units=442fc7dd0f9bdb54 keys=bbbb912d46bc6ec5 hop=b3e3cd60df3e5d28
CREATE VIEW v AS SELECT c.id, c.name, r.id AS referrer_id, r.name AS referrer, r.tier AS referrer_tier␊             FROM customers c JOIN customers r ON r.id = c.referrer_id
-- = Spj build=72040486f5e0d9dc refresh=db92ae140d8312af chunk-units=725a79e42bf7304f units=1adc860db3924609 keys=836e1a018d85b5f1 hop=4664d15e833f423b
CREATE VIEW v AS SELECT o.customer_id, COUNT(*) AS n_lines, SUM(i.qty * i.price) AS revenue,␊                    MIN(o.created_at) AS first_order, MAX(o.created_at) AS last_order, AVG(i.qty) AS avg_qty␊             FROM orders o JOIN order_items i ON i.order_id = o.id␊             WHERE o.status <> 'cancelled'␊             GROUP BY o.customer_id␊             HAVING COUNT(*) > 1
-- = Grouped build=b757e85125d11574 refresh=2f70364ad15ab0f2 chunk-units=b18a83e3241fb2ce units=32f9407643a7ac47 lookup=a2a256cfc6a569d2 hop=4b739aeb4cc4d078
CREATE VIEW v AS SELECT status AS st, COUNT(*) AS n, SUM(id % 7) AS s, MAX(shipped_at) AS last_shipped␊             FROM orders GROUP BY st
-- = Grouped build=2d315c7bdfef84dd refresh=e26959bcc6ed6270 chunk-units=b2cbc1b9e115c09f units=80ad8d00f9950e0d
CREATE VIEW v AS SELECT p.category, COUNT(*) AS n_lines, SUM(i.qty) AS units, MAX(i.price) AS max_price,␊                    MIN(i.discount) AS min_discount␊             FROM order_items i JOIN products p ON p.id = i.product_id␊             GROUP BY 1
-- = Grouped build=c8a308f7ddfc644e refresh=f474cf4448761360 chunk-units=32ecefdae7bbc010 units=800218a3c35716bf lookup=9c8f12fdda590ba7 hop=8c086ce3814eac3b
CREATE VIEW v AS SELECT c.region_id, COUNT(DISTINCT o.id) AS n_orders, SUM(pay.amount) AS paid, MAX(pay.paid_at) AS last_paid␊             FROM payments pay JOIN orders o ON o.id = pay.order_id JOIN customers c ON c.id = o.customer_id␊             GROUP BY c.region_id
-- = Grouped build=4945d686831d6650 refresh=3a95fa41e4ed2559 chunk-units=e2ab4c0b22b57bd7 units=29e118e6f8924e17 lookup=64b2393f98a2e91b combination=40addf4146f022a0 hop=c876f8757124a12b
CREATE VIEW v AS SELECT COUNT(*) AS n, SUM(CASE WHEN status = 'paid' THEN 1 ELSE 0 END) AS n_paid,␊                    MAX(created_at) AS latest, MIN(id) AS min_id␊             FROM orders
-- = Global build=a0fee9e3a4f8ff92
CREATE TABLE inventory ( region_id INT NOT NULL, product_id INT NOT NULL, qty INT NOT NULL DEFAULT 0, reserved INT NOT NULL DEFAULT 0, PRIMARY KEY (region_id, product_id) )
CREATE VIEW v AS SELECT inv.region_id, inv.product_id, inv.qty - inv.reserved AS available, p.sku, r.name AS region␊             FROM inventory inv JOIN products p ON p.id = inv.product_id LEFT JOIN regions r ON r.id = inv.region_id
-- = Spj build=9a8fca166f20b9f7 refresh=355de72adc93ffa3 chunk-units=cc7a53cc80d7e241 units=a971e593d28f812c keys=af03ebef855e0bce hop=cfb9a6b930ef1f17
CREATE VIEW v AS SELECT id, order_id, DATE(paid_at) AS pay_day, amount * 100 AS cents, UPPER(method) AS m␊             FROM payments WHERE paid_at IS NOT NULL
-- = Spj build=fe127526fdd37f3d refresh=e85fa5a9276dfabf chunk-units=fc414c5f3be18791 units=cf97f960b98cb2bc
CREATE VIEW v AS SELECT id, sku, price FROM products WHERE active = 1
-- = Spj build=09e85aa0e1c4ddf2 refresh=1032c5ff39aee8f9 chunk-units=bd8119191ff03ea2 units=247e8983a8b0332f
CREATE TABLE events_log ( customer_id INT NULL, kind VARCHAR(20) NOT NULL, amount DECIMAL(10,2) NULL, happened_at DATETIME NOT NULL )
CREATE VIEW v AS SELECT kind, customer_id, COUNT(*) AS n, SUM(amount) AS total FROM events_log GROUP BY kind, customer_id
-- = Grouped build=5462c3e8c133c214 refresh=fcd71331e973d4b2 chunk-units=169187a2c6997dfa units=67c5b5205ef0c337
CREATE VIEW v AS SELECT customer_id, kind, amount FROM events_log WHERE amount > 50
-- = Spj build=7be23ca53db6a985 refresh=60391e0fb92d07a0 chunk-units=957b471d9873fee6 units=da779e9676c8d4e3
CREATE VIEW v AS SELECT DISTINCT method, status FROM payments
-- = Grouped build=f3b670d53dc65212 refresh=3a8b266ab97c5c7d chunk-units=4b172447f3b8354c units=9e4a2737f5a2c0a1
CREATE VIEW v AS SELECT 'c' AS kind, id, name FROM customers WHERE tier = 'gold'␊             UNION SELECT 'p', id, name FROM products WHERE active = 1
-- = Full("set operation (UNION/INTERSECT/EXCEPT)") full=cee1918629d53bab
CREATE VIEW v AS SELECT id, sku, price FROM products WHERE active = 1 ORDER BY price DESC, id LIMIT 5
-- = Global build=fa423a80cfd4bf3f
CREATE VIEW v AS SELECT c.id, c.name FROM customers c␊             WHERE c.id IN (SELECT o.customer_id FROM orders o JOIN payments p ON p.order_id = o.id WHERE p.amount > 400)
-- = Spj build=25d1f2ef3e846c6f refresh=7aaabc9cd88d57b5 chunk-units=5d8645529bac3ae3 units=cf7e4c4eb86e8dab lookup=941c06814aaec901
CREATE TABLE fk_children ( parent_id INT NOT NULL, seq INT NOT NULL, qty INT NOT NULL, PRIMARY KEY (parent_id, seq), CONSTRAINT fk_children_parent FOREIGN KEY (parent_id) REFERENCES fk_parents (id) ON DELETE CASCADE ON UPDATE CASCADE )
CREATE TABLE fk_groups ( id INT NOT NULL PRIMARY KEY, name VARCHAR(30) NOT NULL )
CREATE TABLE fk_parents ( id INT NOT NULL PRIMARY KEY, group_id INT NULL, label VARCHAR(30) NOT NULL, KEY k_group (group_id), CONSTRAINT fk_parents_group FOREIGN KEY (group_id) REFERENCES fk_groups (id) ON DELETE CASCADE ON UPDATE CASCADE )
CREATE VIEW v AS SELECT ch.parent_id, ch.seq, ch.qty, p.label, g.name AS grp␊             FROM fk_children ch JOIN fk_parents p ON p.id = ch.parent_id LEFT JOIN fk_groups g ON g.id = p.group_id
-- = Spj build=d3f5f5fbf024b1cf refresh=52135149dc99f137 chunk-units=addc187108a85477 units=4afbf29c036d7e08 keys=15fab7516a257e4c hop=417a5d658a34fc3f
CREATE VIEW v AS SELECT parent_id, COUNT(*) AS n, SUM(qty) AS total FROM fk_children GROUP BY parent_id
-- = Grouped build=fbbf0f0a1b0fc35b refresh=50fda454657149b9 chunk-units=d012a2ac5358eb2e units=0c18ecf0ef57033a seed=4f9a536f84bbb5aa
CREATE VIEW v AS SELECT parent_id, seq, qty FROM fk_children WHERE qty >= 0
-- = Spj build=c010640535147b1e refresh=16b1f4cda6ef15dd chunk-units=7940aa89bac8385e units=e90143b808ba905b seed=e35af8f12b6f9942
CREATE TABLE fk_notes ( id INT NOT NULL PRIMARY KEY, parent_id INT NULL, body VARCHAR(40) NOT NULL, KEY k_parent (parent_id), CONSTRAINT fk_notes_parent FOREIGN KEY (parent_id) REFERENCES fk_parents (id) ON DELETE SET NULL ON UPDATE CASCADE )
CREATE VIEW v AS SELECT id, parent_id, body FROM fk_notes
-- = Spj build=a360e70fdfdb7fa0 refresh=f93dc54239df9ebd chunk-units=1f764283e633dc87 units=e48ce42bb6aa90d5 seed=8ce7f3afbb32b121
CREATE VIEW v AS SELECT parent_id, COUNT(*) AS n FROM fk_notes GROUP BY parent_id
-- = Grouped build=bfa31ec1f28aa859 refresh=0363def813db7c5a chunk-units=1c8879fefef75d7e units=865ce34a5f583bcc seed=4f9a536f84bbb5aa
CREATE VIEW v AS SELECT group_id, COUNT(*) AS n FROM fk_parents GROUP BY group_id
-- = Grouped build=215937ba6d71832f refresh=21ae20e0417a10e4 chunk-units=a68f3e449f09c63b units=81bcde04e80282ad
CREATE TABLE customer_addresses ( customer_id INT NOT NULL, seq INT NOT NULL, city VARCHAR(30) NOT NULL, PRIMARY KEY (customer_id, seq), CONSTRAINT fk_addr_customer FOREIGN KEY (customer_id) REFERENCES customers (id) ON DELETE CASCADE ON UPDATE CASCADE )
CREATE VIEW v AS SELECT a.customer_id, a.seq, a.city, c.name FROM customer_addresses a JOIN customers c ON c.id = a.customer_id
-- = Spj build=b468a0b0ec2a0ea4 refresh=55390c737b04ef0a chunk-units=092257e1f4e516a9 units=388206c5dbbbb45c keys=6a45fa9d6b1251c6 hop=80ea668c902026d0
CREATE VIEW v AS SELECT city, COUNT(*) AS n FROM customer_addresses GROUP BY city
-- = Grouped build=0b8e7bf97f049005 refresh=cccc225bfd12492d chunk-units=fe796b61f42a421a units=6a80a0695be544e4 seed=7805a7e76e3381ce
-- tests/cte/definitions.rs
CREATE TABLE customers (id INT NOT NULL PRIMARY KEY, ref INT NULL)
CREATE TABLE orders (id INT NOT NULL PRIMARY KEY, customer_id INT NULL, total INT NOT NULL)
CREATE VIEW v AS SELECT c.id FROM customers c WHERE c.ref NOT IN (SELECT o.customer_id FROM orders o WHERE o.total > 400)
-- = Spj build=9e7b61d466b54539 refresh=c636a72bcc01d7d9 chunk-units=eb2405649892914a units=86f4f876f931e8c0 lookup=a5dfc8a894421dbe
CREATE TABLE payments (id INT NOT NULL PRIMARY KEY, order_id INT NULL, amount INT NOT NULL)
CREATE VIEW v AS SELECT c.id FROM customers c WHERE c.ref NOT IN␊             (SELECT o.customer_id FROM orders o JOIN payments p ON p.order_id = o.id WHERE p.amount > 400)
-- = Spj build=900ddb48ff0e7894 refresh=dc2be430582651f3 chunk-units=7b88df8c4ce6ef4e units=7a0c8366b567f0e5 lookup=bd1c1ad840ac8f71 combination=2a3c0c11fd6ec1e9
CREATE VIEW v AS SELECT c.ref, COUNT(*) AS n FROM customers c␊             WHERE c.id NOT IN (SELECT o.customer_id FROM orders o WHERE o.total > 400) GROUP BY c.ref
-- = Grouped build=65fd144abc8ae4d6 refresh=6658730d336622c4 chunk-units=65fc3a638a89e585 units=92db6cc752cd4469 lookup=810cec79f9de1335
CREATE VIEW v AS SELECT COUNT(*) AS n FROM customers c WHERE c.ref NOT IN (SELECT o.customer_id FROM orders o WHERE o.total > 400)
-- = Global build=4a7db2fc17bfd22a
CREATE VIEW v AS SELECT c.id FROM customers c WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.total > 400 AND o.customer_id = c.ref)
-- = Spj build=464b9aedd20a0008 refresh=3a220f395d6e0aac chunk-units=26324a9db22e6d0d units=7c94b8d6d5480db6 lookup=c86ee4f4fa373eac
CREATE TABLE t1 (id INT PRIMARY KEY, ref INT NULL)
CREATE TABLE t2 (id INT PRIMARY KEY, k INT NULL, amount INT NULL)
CREATE VIEW v AS SELECT id FROM t1 WHERE ref NOT IN (SELECT k FROM t2 WHERE amount > 400) ORDER BY id
-- = Spj build=3b240d1602491afc refresh=246fc8c5eab0f7f2 chunk-units=f19a734cda7fa973 units=b8ba8900e40e7911 lookup=5908932ee6c3472f
CREATE TABLE lz_t (id INT NOT NULL PRIMARY KEY)
CREATE VIEW v AS SELECT id␊FROM lz_t␊WHERE id > 0
-- = Spj build=71df44001a8a580d refresh=effb2b329dc1a4af chunk-units=969403f8869546af units=76a1cd5631aa7ea9
CREATE VIEW v AS SELECT id FROM lz_t
-- = Spj build=129a9dcc26c04308 refresh=8f0f802eaba993d5 chunk-units=ce3718888490aa20 units=8cb687d1432da35b
CREATE TABLE g2_c (id INT NOT NULL PRIMARY KEY, num INT NOT NULL)
CREATE VIEW g2_ctl AS SELECT id FROM g2_c
-- = Spj build=fbbf8398f7f8448b refresh=3d3ae026f924f91c chunk-units=d59f8b83a7fbc2bf units=f52ede9c33d24e8c
-- tests/cte/defs.rs
CREATE TABLE orders ( id BIGINT NOT NULL PRIMARY KEY, customer_id INT NULL, status ENUM('new','paid','shipped','cancelled','refunded') NOT NULL DEFAULT 'new', created_at DATETIME(6) NOT NULL, shipped_at TIMESTAMP(6) NULL DEFAULT NULL, note VARCHAR(255) NULL, KEY k_customer (customer_id) )
CREATE VIEW v AS WITH paid AS (SELECT id, customer_id, created_at, status FROM orders WHERE status IN ('paid','shipped'))␊             SELECT id, customer_id, created_at FROM paid
-- = Spj build=7fe91d86afe7c1c2 refresh=5e3b83c6ecec2c40 chunk-units=456267eab5cd2b47 units=c7a32337800d74b0
CREATE TABLE customers ( id INT NOT NULL PRIMARY KEY, region_id INT NULL, referrer_id INT NULL, name VARCHAR(64) NOT NULL, email VARCHAR(128) NULL, tier ENUM('bronze','silver','gold','platinum') NULL, flags SET('vip','newsletter','blocked','test') NOT NULL DEFAULT '', credit DECIMAL(12,2) NULL, birth DATE NULL, meta JSON NULL, signup_ts TIMESTAMP(6) NULL DEFAULT NULL, last_seen_at DATETIME(6) NULL, KEY k_region (region_id), KEY k_referrer (referrer_id) )
CREATE VIEW v AS WITH c AS (SELECT id, name, tier FROM customers WHERE tier IS NOT NULL)␊             SELECT o.id, o.status, c.name AS customer, c.tier FROM orders o JOIN c ON c.id = o.customer_id
-- = Spj build=e340a62f85f4fe81 refresh=6b3ec552365f751a chunk-units=44996c00654b24b1 units=1434be6a253e51a8 keys=66d491ebb57c4494 hop=50b16e32ae35cfbb
CREATE VIEW v AS WITH c AS (SELECT id, name, tier FROM customers WHERE tier IS NOT NULL)␊             SELECT c.id, c.tier, COUNT(*) AS n FROM c JOIN orders o ON o.customer_id = c.id GROUP BY c.id, c.tier
-- = Grouped build=f94ab9af04281232 refresh=fda940fbc093ad91 chunk-units=c4a960b8d60808d1 units=59339779930ff196
CREATE VIEW v AS WITH c AS (SELECT id, referrer_id, region_id, name FROM customers)␊             SELECT a.id, a.name, b.name AS referrer, b2.name AS referrer2, x.id AS neighbour␊             FROM c a JOIN c b ON b.id = a.referrer_id␊             LEFT JOIN c b2 ON b2.id = b.referrer_id␊             LEFT JOIN c x ON x.region_id = a.region_id AND x.id = a.id + 1
-- = Spj build=f518881e66d9cb89 refresh=29c288fa4aecad6a chunk-units=bb00b16e141e5d21 units=f5dc457e1954f18f keys=5a95661b335ea4ab hop=66f8b90b697479c3
CREATE VIEW v AS WITH t (oid, line, amount) AS (SELECT order_id, line_no, qty * price FROM order_items)␊             SELECT oid, line, amount, amount * 2, ROUND(amount / 3, 2) FROM t WHERE amount > 50
-- = Spj build=0fd8389d3b515628 refresh=52526e68a5c67ab7 chunk-units=d0fe20d567385f2a units=b6b662b8f7c5f34c
CREATE VIEW v AS WITH o AS (SELECT id, customer_id FROM orders WHERE status <> 'cancelled'),␊                  oc AS (SELECT o.id, c.name, c.region_id FROM o JOIN customers c ON c.id = o.customer_id)␊             SELECT oc.id, oc.name, r.name AS region FROM oc LEFT JOIN regions r ON r.id = oc.region_id
-- = Spj build=3c7590939543f67e refresh=9713ff552690af94 chunk-units=b486c17772715d0a units=dbbdf00a2d0ba8ec keys=c84871f48826fced hop=9276ba8e2aa3e049
CREATE VIEW v AS WITH x AS (SELECT d.oid, d.amount FROM␊                          (WITH li AS (SELECT order_id AS oid, line_no, qty * price AS amount FROM order_items)␊                           SELECT oid, line_no, amount FROM li WHERE amount > 10) d)␊             SELECT oid, amount FROM x
-- = Spj build=4fe5ae8b6cdfac31 refresh=7f995a815d004062 chunk-units=ef8f45bca78cf03f units=5b18f3963232267b
CREATE VIEW v AS WITH orders AS (SELECT id, customer_id, status FROM orders WHERE status = 'new')␊             SELECT id, customer_id FROM orders
-- = Spj build=0f45fb1f63c3358d refresh=5a705ec5228a40c1 chunk-units=611b3733d68218a8 units=4211c67a9a07c59b
CREATE TABLE payments ( id BIGINT NOT NULL PRIMARY KEY, order_id BIGINT NULL, method ENUM('card','paypal','wire','cash') NOT NULL, amount DECIMAL(12,2) NOT NULL, status VARCHAR(16) NOT NULL DEFAULT 'ok', paid_at TIMESTAMP(6) NULL DEFAULT NULL, KEY k_order (order_id) )
CREATE VIEW v AS SELECT o.id, p.v FROM orders o LEFT JOIN (SELECT order_id, CHAR(65 + (amount > 10)) AS v FROM payments WHERE status = 'ok') p␊             ON p.order_id = o.id
-- = Spj build=9fed69a0c8e335e6 refresh=9fc6e80d286f6e09 chunk-units=fd982d19ba5b18cf units=d4271561806bd1e7
CREATE VIEW v AS SELECT o.id, p.v, p.c FROM orders o LEFT JOIN (SELECT order_id, CHARSET(method) AS v, COERCIBILITY(method) AS c FROM payments WHERE status = 'ok') p␊             ON p.order_id = o.id
-- = Spj build=6930c179eb81df19 refresh=5a13e226e20e336f chunk-units=fd982d19ba5b18cf units=d4271561806bd1e7
CREATE VIEW v AS SELECT o.id, (SELECT CHAR(65 + (p.amount > 10)) FROM payments p WHERE p.id = o.id) AS v FROM orders o
-- = Spj build=dd402fcea569b8ce refresh=c893a62f1236aabf chunk-units=46d1f541432a0534 units=586e0f5528ec4515
CREATE VIEW v AS SELECT c.tier, COUNT(*) AS n FROM customers c␊             WHERE EXISTS (SELECT 1 FROM orders o JOIN payments p ON p.order_id = o.id␊                           WHERE o.customer_id = c.id AND p.status = 'ok' AND p.amount > 200)␊             GROUP BY c.tier
-- = Grouped build=8af9995a04027fda refresh=38db0c4438706162 chunk-units=7fdbc5f93f102aea units=818ec07285a4230e lookup=0e4ef515b522958a combination=14a12407552ef1e2
CREATE VIEW v AS SELECT c.id, c.name FROM customers c␊             WHERE NOT EXISTS (SELECT 1 FROM orders o JOIN order_items i ON i.order_id = o.id WHERE o.customer_id = c.id AND i.qty > 3)
-- = Spj build=64554a5bd5cc2279 refresh=d50bf0f371308441 chunk-units=851550f449983343 units=d0436f0aa9c7b719 lookup=585c625353a549fb
CREATE VIEW v AS SELECT o.id, o.status FROM orders o␊             WHERE o.customer_id NOT IN (SELECT c.id FROM customers c JOIN regions r ON r.id = c.region_id WHERE r.tax_rate > 0.05)
-- = Spj build=942113a9588ec6c9 refresh=7ade0df889ca8f24 chunk-units=1ffbd94cbc0d08c5 units=7c3b115bfcd71aa7 lookup=2cf4895a78b7ce56 combination=baa49126e7452397
CREATE VIEW v AS SELECT meta, COUNT(*) AS n, MAX(id) AS last FROM customers GROUP BY meta
-- = Grouped build=f23c07b2713cafcb refresh=b5aed0b4efb628dc chunk-units=8cbde2b737f5bf5f units=1834b35cf8afc33c lookup=ee47a27cd5a5fa0d
CREATE VIEW v AS SELECT JSON_UNQUOTE(JSON_EXTRACT(meta, '$.lang')) AS lang, COUNT(*) AS n FROM customers␊             GROUP BY JSON_UNQUOTE(JSON_EXTRACT(meta, '$.lang'))
-- = Grouped build=b5415da672388a98 refresh=f88604ca8f2f94c8 chunk-units=3470d5e3e4b3d67e units=d4b02b62d999c71c lookup=0efddab6914716a9
CREATE VIEW v AS SELECT JSON_EXTRACT(meta, '$.lang') AS lang, COUNT(*) AS n FROM customers GROUP BY JSON_EXTRACT(meta, '$.lang')
-- = Full("group key `JSON_EXTRACT(meta, '$.lang')` is a JSON value computed by a function (MariaDB compares it as JSON, its unit filter as text): group by the column, or by its text with ->> / JSON_UNQUOTE") full=40082d8d5d10cf20
CREATE VIEW v AS SELECT o.id, (SELECT o.note FROM payments p WHERE p.id = o.id * 10) AS v,␊                    (SELECT CONCAT(o.status, 'x') FROM payments p WHERE p.id = o.id * 10) AS w FROM orders o
-- = Spj build=a50ab6ed111dc6b6 refresh=b93fb8c00c8c16c3 chunk-units=4677ab26069e1bc4 units=db19dffd18f5c15e keys=a7952f940655eeb8
CREATE VIEW v AS SELECT o.id, o.status FROM orders o WHERE (SELECT o.note FROM payments p WHERE p.id = o.id * 10) IS NULL
-- = Spj build=1f95987f221655c8 refresh=dd24611b29cb7cd6 chunk-units=8acaf7b693191fb2 units=c48227305ad4b8b9 lookup=3462557c0430bcac
CREATE VIEW v AS SELECT o.id, o.status FROM orders o WHERE o.note <> 'a␊b'␊             AND EXISTS (SELECT 1 FROM order_items i WHERE i.order_id = o.id AND i.qty > 1)
-- = Spj build=623f44973439157a refresh=073f655b6ffaf051 chunk-units=41d2a2056a08ed9a units=1bcd8d363c67ef44
CREATE VIEW v AS WITH t0 AS (SELECT id, customer_id, status FROM orders)␊             , t1 AS (SELECT a.id, a.customer_id, a.status FROM t0 a JOIN t0 b ON b.id = a.id)␊             , t2 AS (SELECT a.id, a.customer_id, a.status FROM t1 a JOIN t1 b ON b.id = a.id)␊             , t3 AS (SELECT a.id, a.customer_id, a.status FROM t2 a JOIN t2 b ON b.id = a.id)␊             , t4 AS (SELECT a.id, a.customer_id, a.status FROM t3 a JOIN t3 b ON b.id = a.id)␊             , t5 AS (SELECT a.id, a.customer_id, a.status FROM t4 a JOIN t4 b ON b.id = a.id)␊             , t6 AS (SELECT a.id, a.customer_id, a.status FROM t5 a JOIN t5 b ON b.id = a.id)␊             SELECT id, status FROM t6
-- = Full("inlining the WITH clause reads 64 table references in one SELECT (budget 32): CTE `t5` is referenced 2 times") full=0920d01ec2802b39
CREATE VIEW v AS SELECT * FROM orders JOIN customers USING (id)
-- = Spj build=8486920c16107dec refresh=53adf9d3f7d92dec chunk-units=dd6c9878e05b572b units=9fad106cf09341bd
CREATE VIEW v AS SELECT * FROM customers NATURAL JOIN regions
-- = Spj build=b07e9e14345abd58 refresh=883eb8e51532a5ff chunk-units=a0609f154b27b514 units=cdd2daf16441d7a0
CREATE VIEW v AS SELECT * FROM orders RIGHT JOIN customers USING (id)
-- = Spj build=396e4424fe89abb8 refresh=ffcf1a31484baebb chunk-units=4a7e8708ca1258dc units=d76c7e7adadceddd
CREATE VIEW v AS SELECT o.id, p.method, p.amount, p.has_payment␊             FROM orders o LEFT JOIN (SELECT order_id, method, amount, 1 AS has_payment FROM payments WHERE status = 'ok') p␊             ON p.order_id = o.id
-- = Spj build=c6404bdce2d6f3a8 refresh=0dcce0f4627349c0 chunk-units=fd982d19ba5b18cf units=d4271561806bd1e7
CREATE VIEW v AS SELECT x.id, x.name, r.name AS region␊             FROM (SELECT id, name, region_id FROM customers WHERE credit > 100) x␊             LEFT JOIN regions r ON r.id = x.region_id
-- = Spj build=50ad8e8ef5a96ef3 refresh=ca7db85e85b43457 chunk-units=e13aaa460d168837 units=b5a0e1b4347db325 keys=9a5a8cfb51ebe5dc hop=54f6b11290ebd339
CREATE VIEW v AS SELECT o.id, o.status, c.name AS customer FROM customers c RIGHT JOIN orders o ON o.customer_id = c.id
-- = Spj build=660ddecfd31e8bac refresh=26588cf3ccf98467 chunk-units=cf59c1adea03f697 units=bb76a769c839a747 keys=04adb6601c98cbeb hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT i.order_id, i.line_no, p.sku FROM order_items i STRAIGHT_JOIN products p ON p.id = i.product_id
-- = Spj build=c0fe9f8198a087d0 refresh=bd2c0673c64fcdf9 chunk-units=02fe2fc1f9cee461 units=647515f79440d08a keys=fe86e4817716a93f hop=dc25ed0479e3b03f
CREATE VIEW v AS SELECT o.id, i.line_no, c.name FROM (orders o JOIN order_items i ON i.order_id = o.id)␊             JOIN customers c ON c.id = o.customer_id
-- = Spj build=95e35f952ea81399 refresh=0776282edcd70daa chunk-units=544cba95e98fec91 units=f2c8c53bea877066 keys=d2277293001bf851 hop=50b16e32ae35cfbb
CREATE VIEW v AS WITH t AS (SELECT o.customer_id, COUNT(*) AS n, SUM(i.qty) AS q␊                        FROM orders o JOIN order_items i ON i.order_id = o.id GROUP BY o.customer_id)␊             SELECT customer_id, n, q FROM t WHERE n > 1 AND (customer_id IS NULL OR customer_id > 3)
-- = Grouped build=e6bcaebe0139d988 refresh=b62885f6b58ff844 chunk-units=31fe155d57c49008 units=47e70d6f887faafe lookup=12e2da5da759bbc6 hop=b7a70c800982d627
CREATE VIEW v AS WITH t AS (SELECT COUNT(*) AS n, SUM(amount) AS s, MAX(paid_at) AS last_paid FROM payments WHERE status = 'ok')␊             SELECT n, s, last_paid FROM t
-- = Global build=36035656bbaeaa84
CREATE VIEW v AS WITH t AS (SELECT order_id, SUM(qty * price) AS amount, COUNT(*) AS n FROM order_items GROUP BY order_id)␊             SELECT o.id, o.status, t.amount, t.n FROM orders o JOIN t ON t.order_id = o.id WHERE t.n > 1
-- = Grouped build=5890c92a919530f3 refresh=a863989c63192743 chunk-units=6ae3085521b54d63 units=3248b20a5724e236
CREATE VIEW v AS WITH t AS (SELECT order_id, SUM(qty) AS units FROM order_items GROUP BY order_id)␊             SELECT t.order_id, c.name, c.tier, t.units FROM t␊             JOIN orders o ON o.id = t.order_id JOIN customers c ON c.id = o.customer_id
-- = Grouped build=807e81aa1442a44e refresh=8386be6366e00342 chunk-units=05da884fe8c2a1f3 units=3dcd82e558b28d67 lookup=11fe3fe45b9d7f16 hop=ecca37e5028707e1
CREATE VIEW v AS WITH e AS (SELECT customer_id, kind, amount FROM events_log WHERE amount IS NOT NULL)␊             SELECT customer_id, kind, COUNT(*) AS n, SUM(amount) AS s FROM e GROUP BY customer_id, kind
-- = Grouped build=5cce6dee1879ef53 refresh=961c9afa4d8a0c43 chunk-units=21b4985fad831e0e units=e5afb83615d1d134
CREATE VIEW v AS WITH t AS (SELECT DISTINCT p.category, i.qty > 5 AS big FROM order_items i JOIN products p ON p.id = i.product_id)␊             SELECT category, big FROM t
-- = Grouped build=ada92653c0713217 refresh=0c554e32b4cc62f9 chunk-units=d4268f1342e8def9 partial=2e58de916dd0946f units=a0e85574c0752fa3 lookup=78a2275c96af282a
CREATE VIEW v AS SELECT DISTINCT o.status, c.tier FROM orders o LEFT JOIN customers c ON c.id = o.customer_id
-- = Full("group key on the NULL side of a LEFT JOIN") full=a5c9c8b54aaefcd4
CREATE VIEW v AS SELECT o.id, o.status FROM orders o␊             WHERE o.customer_id IN (SELECT id FROM customers WHERE tier IN ('gold','platinum'))
-- = Spj build=460f45e5ebbf87ca refresh=fdb42515da2ed15e chunk-units=d0e3a7bb5dbb0d13 units=c1c87b59d8bbde57 keys=de82ffc50736572e hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT o.id, o.created_at FROM orders o␊             WHERE EXISTS (SELECT 1 FROM order_items i WHERE i.order_id = o.id AND i.qty > 3)
-- = Spj build=b6247d1c9c91542d refresh=fc1d32105591c133 chunk-units=6326d8b5fc07f33c units=1d199f13aaccd7f9
CREATE VIEW v AS SELECT o.id, o.status FROM orders o␊             WHERE NOT EXISTS (SELECT 1 FROM payments p WHERE p.order_id = o.id AND p.status = 'ok')
-- = Spj build=79d2c162363035d8 refresh=47e0fafed6209bcf chunk-units=8819a492e8c5534e units=58ba142d194e278b
CREATE VIEW v AS SELECT c.id, c.name FROM customers c WHERE c.id IN (SELECT customer_id FROM orders WHERE status = 'paid')
-- = Spj build=fc6f0bc2991446da refresh=238d68efd8abac47 chunk-units=d358574e8f1b9682 units=ce3cbed55b6825e3
CREATE VIEW v AS WITH vip AS (SELECT id FROM customers WHERE FIND_IN_SET('vip', flags) > 0)␊             SELECT id, customer_id FROM orders WHERE customer_id IN (SELECT id FROM vip)
-- = Spj build=7afbc3e7c47fd155 refresh=2d258f91abc5d520 chunk-units=709b96c9da7d45aa units=d51b83bf87c4ff27 keys=4c097f135ea221d7 hop=d483ac866d8d4d49
CREATE VIEW v AS SELECT o.id, o.status FROM orders o WHERE o.customer_id IN (SELECT referrer_id FROM customers WHERE tier = 'gold')
-- = Spj build=496ee4de989e7a4f refresh=3a3a3580e6960fc7 chunk-units=8eae8a3a282eb19d units=450bc844479bb626 lookup=4d8f91c2a9437288
CREATE VIEW v AS SELECT c.id, c.name FROM customers c WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.referrer_id)
-- = Spj build=0cc03266a6e9443f refresh=c972a47867c52122 chunk-units=79aaff9c8231dfdb units=522f3bb0950c24be lookup=f4d9621b710702ad
CREATE VIEW v AS SELECT o.customer_id, COUNT(*) AS n FROM orders o␊             WHERE EXISTS (SELECT 1 FROM customers c WHERE c.id = o.customer_id AND c.region_id IS NOT NULL)␊             GROUP BY o.customer_id
-- = Grouped build=369cd3df61802e95 refresh=f64822f0da99150a chunk-units=20f369fdf88138ec units=95f1a73c865e3520
CREATE VIEW v AS SELECT o.id, o.status, (SELECT name FROM customers c WHERE c.id = o.customer_id) AS customer,␊                    (SELECT COALESCE(tier, 'none') FROM customers c2 WHERE c2.id = o.customer_id) AS tier␊             FROM orders o
-- = Spj build=e686a8374d0149c8 refresh=ecf05c3223fc4e58 chunk-units=164752dde52d4bbc units=3138be0c678054bc keys=6c0cb24126eae58a hop=5a11fdd1dcd2fc8c
CREATE VIEW v AS SELECT i.order_id, i.line_no, (SELECT sku FROM products p WHERE p.id = i.product_id) FROM order_items i
-- = Spj build=bb191ab636fb5638 refresh=322f8cb2b96f4206 chunk-units=c591ecd1d4f3acb2 units=5f4762fd7b2fde57 keys=9eb45717907ffd3d hop=dc25ed0479e3b03f
CREATE VIEW v AS SELECT o.id, o.created_at FROM orders o WHERE (SELECT region_id FROM customers c WHERE c.id = o.customer_id) = 2
-- = Spj build=f79ab5f53092b791 refresh=ce58db1ad96728b1 chunk-units=08b0b593264dc577 units=6f294805c5387291 keys=04e8d55b8eeb5d92 hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT id, customer_id, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY created_at, id) AS rn,␊                    COUNT(*) OVER (PARTITION BY customer_id) AS n␊             FROM orders
-- = Grouped build=4ae8bd045743c38a refresh=8a97f4a266c5969b chunk-units=89c84453945d549f units=22d8dfdcb94800d6
CREATE VIEW v AS SELECT id, RANK() OVER (ORDER BY created_at DESC, id) AS r FROM orders WHERE status = 'paid'
-- = Global build=1f9bcc7965476cf1
CREATE VIEW v AS SELECT o.id, c.name, COUNT(i.line_no) AS n_lines␊             FROM orders o LEFT JOIN customers c ON c.id = o.customer_id LEFT JOIN order_items i ON i.order_id = o.id␊             GROUP BY o.id, c.name
-- = Grouped build=5676b82ac6c829ec refresh=52c49f96d50e5609 chunk-units=58d932c97cfe7e1f units=d0f384105d33ee04 lookup=cd28ee0870732c46 hop=88e6726f9416c6fd
CREATE VIEW v AS SELECT DISTINCT c.id, c.name, c.tier FROM orders o JOIN customers c ON c.id = o.customer_id WHERE o.status = 'paid'
-- = Grouped build=47ef8055f836c5d2 refresh=cd9a5b6330459f47 chunk-units=2a64b818534233cc units=c791e770fd06ce23
CREATE VIEW v AS SELECT o.id, o.status FROM orders o LEFT JOIN payments p ON p.order_id = o.id AND p.status = 'ok' WHERE p.id IS NULL
-- = Spj build=aaa3c68afb2787a8 refresh=c8e7948f059de550 chunk-units=1a6fb896d9327fc7 units=e39c66b7a4a25dba
CREATE VIEW v AS WITH t AS (SELECT customer_id, SUM(amount) AS total FROM events_log GROUP BY customer_id)␊             SELECT c.id, c.name, t.total FROM customers c JOIN t ON t.customer_id = c.region_id
-- = Full("GROUP BY in CTE `t` joined to other tables") full=24d1d208b40adb6d
CREATE VIEW v AS WITH u AS (SELECT id, 'o' AS src FROM orders WHERE status = 'paid'␊                        UNION ALL SELECT id, 'p' FROM payments WHERE status = 'ok')␊             SELECT id, src FROM u
-- = Full("UNION ALL in CTE `u` (needs branch plans)") full=c33f7598e15e2232
CREATE VIEW v AS WITH t AS (SELECT id, customer_id, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY created_at, id) AS rn FROM orders)␊             SELECT id, customer_id FROM t WHERE rn = 1
-- = Full("window function in CTE `t`") full=b7119c9deb87e71b
CREATE VIEW v AS WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5)␊             SELECT o.id, r.n FROM orders o JOIN r ON r.n = o.id % 5 + 1
-- = Full("recursive CTE `r`") full=729bacadaa8d4a55
CREATE VIEW v AS WITH t AS (SELECT id, price FROM products ORDER BY price DESC, id LIMIT 5) SELECT id, price FROM t
-- = Full("ORDER BY … LIMIT in CTE `t`") full=18822929c49c8137
CREATE VIEW v AS SELECT id FROM orders WHERE customer_id NOT IN (SELECT referrer_id FROM customers WHERE referrer_id IS NOT NULL)
-- = Spj build=ec7f65cc1ca6f27b refresh=531a8f9c4552111c chunk-units=5d0cd3158516760c units=d70597a5e9f06456 lookup=cc0a595f9508a619
-- tests/cte/edge.rs
CREATE TABLE e_child ( id INT NOT NULL PRIMARY KEY, parent_id INT NULL, code VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL, qty INT NULL, KEY k_parent (parent_id), KEY k_code (code) )
CREATE TABLE e_parent ( id INT NOT NULL PRIMARY KEY, grp INT NULL, code VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL, amount DECIMAL(10,3) NULL, at DATETIME(6) NULL, kind ENUM('b','a','c') NULL, flags BIT(8) NULL, big BIGINT UNSIGNED NULL, KEY k_grp (grp), KEY k_code (code) )
CREATE VIEW v AS WITH c AS (SELECT id, parent_id, qty FROM e_child)␊             SELECT p.id, p.grp, c.id AS child, c.qty FROM e_parent p LEFT JOIN c ON c.parent_id = p.id
-- = Spj build=dc79ae2c9563c9e9 refresh=a821c52c03b90e30 chunk-units=4d929fb2b2a2dc22 units=3109fbb254a00373
CREATE VIEW v AS WITH t AS (SELECT grp, COUNT(*) AS n, SUM(amount) AS s FROM e_parent GROUP BY grp)␊             SELECT grp, n, s FROM t WHERE n >= 1
-- = Grouped build=c6425d12dca63ee3 refresh=e4a705113abd0b11 chunk-units=28e6c8e622a5caef units=3e08f234c4b1dfe3
CREATE VIEW v AS SELECT DISTINCT grp, kind FROM e_parent
-- = Grouped build=45c38bbee49747b1 refresh=20451192467ea92d chunk-units=14c70c85332a9700 units=2dbcf2df31c72fdb
CREATE TABLE e_bag (a INT NULL, b VARCHAR(8) NULL)
CREATE VIEW v AS SELECT DISTINCT a, b FROM e_bag
-- = Grouped build=68c731623880cff8 refresh=81126e53ac7aad87 chunk-units=ec59cf402bcec761 units=cc6a298e5790444c
CREATE VIEW v AS WITH x AS (SELECT a, b FROM e_bag WHERE a IS NOT NULL) SELECT a, COUNT(*) AS n, COUNT(b) AS nb FROM x GROUP BY a
-- = Grouped build=0ee656c7b3271b85 refresh=cef28fa99801b324 chunk-units=cd825aff8113bbb7 units=761c4a7e0a688cd2
CREATE VIEW v AS WITH c AS (SELECT id, code, qty FROM e_child)␊             SELECT p.id, p.code AS pcode, c.id AS cid, c.code AS ccode, c.qty FROM e_parent p JOIN c ON c.code = p.code
-- = Spj build=1496b1983b104a16 refresh=939915158f47b1a4 chunk-units=47976d12815f0bf3 units=2ab65bdf8dce7131 keys=6be8b94d544e25b9 hop=1241fb937d5b19ff
CREATE VIEW v AS SELECT COUNT(*) AS n, MIN(HEX(code)) AS lo, MAX(HEX(code)) AS hi FROM e_parent GROUP BY code
-- = Grouped build=43d1a708fbeae5f9 refresh=dcabdc2bb6256f51 chunk-units=b3a02a32aa9a89af units=dc74311a2d575be0
CREATE VIEW v AS SELECT DISTINCT amount, at, kind, big FROM e_parent
-- = Grouped build=d06d6c219504e899 refresh=be92ecd4e47c27d4 chunk-units=c82baa058e741d9f units=c0748458e011829f
CREATE VIEW v AS SELECT flags, COUNT(*) AS n FROM e_parent GROUP BY flags
-- = Grouped build=50a97d66ab2b4ec3 refresh=a5c89dc06891cda4 chunk-units=6a31e4368d28c0aa units=9cd55c6123b88977
CREATE VIEW v AS WITH c AS (SELECT id, parent_id, qty FROM e_child WHERE qty IS NOT NULL)␊             SELECT parent_id, SUM(qty) AS total, COUNT(*) AS n FROM c GROUP BY parent_id
-- = Grouped build=afee8161e7ee4940 refresh=ffbec8a873fa1ef4 chunk-units=6b347496382164d5 units=d97ffb58ef19063f
CREATE VIEW v AS SELECT p.id, p.code FROM e_parent p WHERE p.id IN (SELECT parent_id FROM e_child WHERE qty > 0)
-- = Spj build=a2a05bae7c267c37 refresh=ad5cfb6642ce0822 chunk-units=995ec52a91866e71 units=bcaacfd823909575
CREATE VIEW v AS SELECT p.id, p.grp FROM e_parent p WHERE NOT EXISTS (SELECT 1 FROM e_child c WHERE c.parent_id = p.id)
-- = Spj build=876a76b73a3819cd refresh=24edd799775085b3 chunk-units=77fa240cfaea70a2 units=9c5f9f51a5bc880b
CREATE VIEW v AS SELECT p.id FROM e_parent p WHERE p.id NOT IN (SELECT parent_id FROM e_child)
-- = Spj build=2c8c61a337392d7b refresh=81ba7939e99f28aa chunk-units=dce7100d73c11679 units=40c21046622d3ea7 lookup=de924c3ea2b3dfb5
CREATE VIEW v AS SELECT grp, SUM(amount) AS s, COUNT(*) AS n FROM e_parent GROUP BY grp HAVING SUM(amount) > 10
-- = Grouped build=66977ee3719fd9f4 refresh=dd2792a5a9d3ce27 chunk-units=1c35ea2db7e826ea units=13cda423a8e165e3
CREATE VIEW v AS WITH p AS (SELECT id, grp, code FROM e_parent)␊             SELECT a.id, b.id AS b_id, c.id AS c_id FROM p a␊             JOIN p b ON b.grp = a.grp AND b.id > a.id␊             JOIN p c ON c.code = a.code AND c.id <> a.id
-- = Spj build=737a370a059c6e32 refresh=5f48ab609c3dd9bb chunk-units=bcd522f4ca4fcc47 units=e29d2c65312fadd2 keys=b228e8d6eb50f931 hop=dd0155b0422624d7
CREATE VIEW v AS WITH a AS (SELECT * FROM (WITH b AS (SELECT id, grp, amount FROM e_parent) SELECT id, grp FROM b WHERE amount > 0) d)␊             SELECT id, grp FROM a
-- = Spj build=e4d626cc4e6622dc refresh=1f83b2c592c93c3b chunk-units=4f4e934c5ed8e81f units=fb838096392cf80d
CREATE VIEW v AS WITH e_child AS (SELECT * FROM e_child WHERE qty > 1) SELECT c.id, c.parent_id, c.code FROM e_child c
-- = Spj build=2c6f7ac6a81e0674 refresh=1fa3c71fb62a268c chunk-units=acd206cc69f44622 units=c4af6510c6a021c9
CREATE VIEW v AS SELECT DISTINCT p.grp, c.qty FROM e_parent p LEFT JOIN e_child c ON c.parent_id = p.id
-- = Full("group key on the NULL side of a LEFT JOIN") full=2a444a24444f5070
CREATE VIEW v AS WITH t AS (SELECT parent_id, SUM(qty) AS q, COUNT(*) AS n FROM e_child GROUP BY parent_id)␊             SELECT p.id, p.code, t.q, t.n FROM e_parent p JOIN t ON t.parent_id = p.id
-- = Grouped build=01c553d3638b1469 refresh=442ca0c797ed01d1 chunk-units=02c811c6cfae5ba6 units=1f63d11a9f4d788a
-- tests/cte/json_keys.rs
CREATE TABLE docs (id INT NOT NULL PRIMARY KEY, doc JSON NULL, grp INT NULL)
CREATE VIEW v AS SELECT doc, SUM(grp) AS s, MIN(id) AS m FROM docs GROUP BY doc
-- = Grouped build=3d9053cb4dcae125 refresh=77522b07d00c7b27 chunk-units=b6cbd3dc7d4d76c0 units=55d5e4af5bdde129 lookup=72395474e32e83b9
CREATE VIEW v AS SELECT JSON_UNQUOTE(JSON_EXTRACT(doc, '$.a')) AS a, COUNT(*) AS n FROM docs GROUP BY a
-- = Grouped build=d488aea469c3302b refresh=0808dabcdf156ec0 chunk-units=7ddd4ec264e851a8 units=331f6da373bc5688 lookup=e0cbba6d8f792343
CREATE VIEW v AS SELECT id, doc FROM docs WHERE grp = 1
-- = Spj build=a43ffd8ac0158ec0 refresh=984120db976805c4 chunk-units=5af682999d895f94 units=6301f813363e03f2
CREATE VIEW v AS SELECT id, grp, SUM(grp) OVER (PARTITION BY id, doc) AS s FROM docs
-- = Grouped build=88c78a3a8ab73e5d refresh=a4e2c26503fb566b chunk-units=df2b157858a01262 units=e45ce7cfd1cb7c0d
CREATE TABLE jd (id INT PRIMARY KEY, g INT, doc JSON)
CREATE VIEW v AS SELECT COUNT(*) FROM jd WHERE (g, doc) IN ((2, '{"a": 1.0, "b": 2}'))
-- = Global build=831d4c15fd56e077
CREATE VIEW v AS SELECT COUNT(*) FROM jd WHERE (g, doc) IN ((2, CAST('{"a": 1.0, "b": 2}' AS JSON)))
-- = Global build=88929823e4f4add3
-- tests/cte/orders_schema.rs
CREATE TABLE l_orders (id INT NOT NULL PRIMARY KEY, customer_id INT NULL, customer VARCHAR(50) NULL, total DECIMAL(10,2) NOT NULL, KEY k_cust (customer_id))
CREATE VIEW v AS SELECT id FROM l_orders ORDER BY total DESC LIMIT 2
-- = Global build=27222ffc9c742c8f
CREATE VIEW v AS SELECT id FROM l_orders ORDER BY total * 2 DESC LIMIT 2
-- = Global build=452047b22985a527
CREATE VIEW v AS SELECT id FROM l_orders ORDER BY -total LIMIT 2
-- = Global build=69e6796211fe72aa
CREATE VIEW v AS SELECT id FROM l_orders ORDER BY ABS(total) DESC, id LIMIT 2
-- = Global build=74c0bda2626be4b9
CREATE VIEW v AS SELECT id FROM l_orders ORDER BY total DESC LIMIT 1 OFFSET 1
-- = Global build=020dbcf0b9de83a0
CREATE VIEW v AS SELECT customer_id FROM l_orders GROUP BY customer_id ORDER BY SUM(total) DESC, customer_id LIMIT 2
-- = Global build=9b5fad3017b21536
CREATE TABLE l_customers (id INT NOT NULL PRIMARY KEY, name VARCHAR(50) NOT NULL)
CREATE VIEW v AS SELECT o.id FROM l_orders o JOIN l_customers c ON c.id = o.customer_id ORDER BY c.name DESC, o.id LIMIT 2
-- = Global build=7a1abfa307c950de
CREATE VIEW v AS SELECT id, total * 2 AS t FROM l_orders ORDER BY t DESC LIMIT 2
-- = Global build=08df2351418dcf9d
CREATE VIEW v AS SELECT d.id FROM (SELECT id, total FROM l_orders) d ORDER BY d.total DESC, d.id LIMIT 2
-- = Global build=4485f71463fdf2ec
CREATE VIEW v AS WITH c AS (SELECT id, total, customer_id FROM l_orders) SELECT c.id FROM c ORDER BY c.total DESC, c.id LIMIT 2
-- = Global build=4485f71463fdf2ec
CREATE VIEW v AS SELECT d.customer_id, COUNT(*) AS n FROM (SELECT customer_id, total FROM l_orders) d␊              GROUP BY d.customer_id ORDER BY SUM(d.total) DESC, d.customer_id LIMIT 2
-- = Global build=904b64614961f2f0
CREATE VIEW v AS SELECT c.id FROM l_customers c ORDER BY (SELECT MAX(o.total) FROM l_orders o WHERE o.customer_id = c.id) DESC, c.id LIMIT 2
-- = Global build=72283ab4592770c6
CREATE VIEW v AS SELECT o.id FROM l_orders o ORDER BY (SELECT c.name FROM l_customers c WHERE c.id = o.customer_id), o.id LIMIT 3
-- = Global build=2c1d5416b40c6b3d
CREATE VIEW v AS SELECT o.id FROM l_orders o ORDER BY o.total >= (SELECT MAX(o2.total) FROM l_orders o2 WHERE o2.customer_id = 1), o.id LIMIT 3
-- = Global build=fb4c79b4368316e4
CREATE VIEW v AS SELECT id, SUM(total) OVER (PARTITION BY customer_id) AS s FROM l_orders
-- = Grouped build=15b187e2ba7ea557 refresh=03eefc124747c515 chunk-units=9b2d66116931e74b units=8f72442aa2957de8
CREATE VIEW v AS SELECT id, ROW_NUMBER() OVER (ORDER BY total DESC, id) AS rn FROM l_orders
-- = Global build=61b2b1ec562eb58b
CREATE VIEW v AS SELECT o.id, RANK() OVER (ORDER BY c.name, o.id) AS rk FROM l_orders o JOIN l_customers c ON c.id = o.customer_id
-- = Global build=aaf1ebb4321bc8bd
CREATE VIEW v AS SELECT id, customer_id, ROW_NUMBER() OVER w AS rn, SUM(total) OVER w AS run FROM l_orders WINDOW w AS (PARTITION BY customer_id ORDER BY id)
-- = Grouped build=c11f7c47a036962f refresh=0e8896903f33658a chunk-units=9b2d66116931e74b units=8f72442aa2957de8
CREATE VIEW v AS SELECT id, ROW_NUMBER() OVER w AS rn FROM l_orders WINDOW w AS (ORDER BY total DESC, id)
-- = Global build=05fa6be7e6676389
CREATE VIEW v AS SELECT id, SUM(total) OVER (w ORDER BY id) AS run FROM l_orders WINDOW w AS (PARTITION BY customer_id)
-- = Grouped build=e70f34ff503ba84f refresh=64093a9f843292c0 chunk-units=9b2d66116931e74b units=8f72442aa2957de8
CREATE TABLE sk_items (code VARCHAR(10) NOT NULL, a INT NOT NULL, b INT NOT NULL, note VARCHAR(40) NULL, g INT GENERATED ALWAYS AS (a + b) VIRTUAL, s INT GENERATED ALWAYS AS (a * 2) STORED, UNIQUE KEY u_code (code), UNIQUE KEY u_ab (a, b), KEY k_a (a))
CREATE VIEW v AS SELECT note, a, g FROM sk_items WHERE s > 2
-- = Spj build=2a3ebc283fd5259b refresh=6981c93f1e3db261 chunk-units=48da614fc52dd3bc units=caad25575320deef
CREATE TABLE sk_orders (id INT NOT NULL PRIMARY KEY, code VARCHAR(10) NULL, qty INT NOT NULL)
CREATE VIEW v AS SELECT o.id, o.qty, i.note, i.g FROM sk_orders o LEFT JOIN sk_items i ON i.code = o.code
-- = Spj build=f86b6235e1914cad refresh=318d95b3503157a7 chunk-units=59c1b4a869716349 units=62355da49a04013e keys=670fb1e5611a1e3f hop=980d76f5722dd98c
CREATE VIEW v AS SELECT DISTINCT code, note, s FROM sk_items
-- = Grouped build=9c4cf720ea1b1fd9 refresh=e8768cd675237ab7 chunk-units=5167db68b88f4d65 units=693759911b45700c
CREATE VIEW v AS SELECT DISTINCT a, b, note, g FROM sk_items
-- = Grouped build=21bdcab3629e23cb refresh=0fec32cb1199dc53 chunk-units=6894e07f1128e696 units=ca09e91c400fe0df
CREATE VIEW v AS SELECT o.id, o.qty FROM sk_orders o WHERE o.code IN (SELECT code FROM sk_items WHERE a > 1)
-- = Spj build=4c504a3d8acf618d refresh=c57b7eb779a0d55a chunk-units=adc9796b28e297a7 units=1beef256c5a9405a keys=18188bf9e628370c hop=980d76f5722dd98c
CREATE VIEW v AS SELECT i.code, i.a FROM sk_items i WHERE i.a NOT IN (SELECT o.qty FROM sk_orders o)
-- = Spj build=ace825f21cfebbea refresh=ac384f9610d17234 chunk-units=9b02f030a55b9c26 units=467aaf84b46ba1eb lookup=70e0ac7a39fd9472
CREATE VIEW v AS SELECT g, COUNT(*) AS n, SUM(s) AS t FROM sk_items GROUP BY g
-- = Grouped build=954c9f32937753eb refresh=9c8b2fdcc989ddea chunk-units=c06cc451a34302b1 units=e9655f78321c600d lookup=3263fe104db113b9
-- tests/cte/routes.rs
CREATE TABLE c_kids (id INT NOT NULL PRIMARY KEY, par_id INT NULL, qty INT NOT NULL, KEY k_par (par_id), CONSTRAINT fk_c_kids_par FOREIGN KEY (par_id) REFERENCES c_pars (id) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE TABLE c_pars (id INT NOT NULL PRIMARY KEY, name VARCHAR(32) NULL, active TINYINT NOT NULL DEFAULT 1)
CREATE VIEW v AS SELECT p.id, p.name FROM c_pars p WHERE EXISTS (SELECT 1 FROM c_kids k WHERE k.par_id = p.id AND k.qty > 5)
-- = Spj build=4821ef7e9c4d9642 refresh=60b0a907303d6112 chunk-units=df701a3a86f1775f units=da8ec0f17c1e5ca4
CREATE VIEW v AS SELECT p.id, p.name FROM c_pars p WHERE p.id IN (SELECT k.par_id FROM c_kids k WHERE k.qty > 1)
-- = Spj build=7ba43c43ae578429 refresh=90c8debb2e25ec6e chunk-units=6bff9a697c7b70fd units=fa724174205567ee
CREATE TABLE sn_kids (id INT NOT NULL PRIMARY KEY, par_id INT NULL, qty INT NOT NULL, KEY k_par (par_id), CONSTRAINT fk_sn_kids_par FOREIGN KEY (par_id) REFERENCES sn_pars (id) ON DELETE SET NULL ON UPDATE SET NULL)
CREATE TABLE sn_pars (id INT NOT NULL PRIMARY KEY, name VARCHAR(32) NULL, active TINYINT NOT NULL DEFAULT 1)
CREATE VIEW v AS SELECT p.id, p.name FROM sn_pars p WHERE EXISTS (SELECT 1 FROM sn_kids k WHERE k.par_id = p.id)
-- = Spj build=5c176184c80454c2 refresh=d9db23a787ff4770 chunk-units=d2e3d984e83eb961 units=e2c26eeacfaed53a
CREATE VIEW v AS SELECT k.id, k.qty, p.name FROM c_kids k LEFT JOIN c_pars p ON p.id = k.par_id
-- = Spj build=4b65a6fbdb1cc7ab refresh=6c030e54e8098e56 chunk-units=ae89d80d57265138 units=914efa1f7afc8836 keys=d712a9c474069848 hop=fa22a02f671d4502
CREATE VIEW v AS SELECT k.id, k.qty, p.name FROM c_kids k JOIN c_pars p ON p.id = k.par_id AND p.active = 1
-- = Spj build=28fc7ae65e8cb802 refresh=6aec3c460507e528 chunk-units=7564ce5f5b68605b units=ce1ea62ea7cbbe87 keys=98ad329e494af3db hop=fa22a02f671d4502
CREATE VIEW v AS SELECT p.id, p.name, k.id AS kid, k.qty FROM c_pars p LEFT JOIN c_kids k ON k.par_id = p.id AND k.qty > 2
-- = Spj build=b5bc92e9c3336364 refresh=3dca4ebfb33e29ba chunk-units=3c35110f89800ccc units=be2c0254796ecc32
CREATE TABLE c_orders (id INT NOT NULL PRIMARY KEY, kid_id INT NULL, KEY k_kid (kid_id))
CREATE VIEW v AS SELECT o.id, k.qty, p.name FROM c_orders o LEFT JOIN c_kids k ON k.id = o.kid_id LEFT JOIN c_pars p ON p.id = k.par_id
-- = Spj build=e4bcc28cde173402 refresh=175e819506280aed chunk-units=34a05cf51eedb229 units=e59c5ec6cde1c8ef keys=47e295f0a4fe766b hop=7c7e5f917ecca8f8
CREATE VIEW v AS SELECT p.id, p.name, COUNT(k.id) AS n FROM c_pars p LEFT JOIN c_kids k ON k.par_id = p.id GROUP BY p.id, p.name
-- = Grouped build=b0e79cdf92f0d710 refresh=757c3f6c5c8716d1 chunk-units=6425daf53b4f2778 units=c29f05ee0289e31d
CREATE TABLE gp (id INT NOT NULL PRIMARY KEY, name VARCHAR(32) NULL)
CREATE TABLE gp_kids (id INT NOT NULL PRIMARY KEY, par_id INT NULL, qty INT NOT NULL, KEY k_par (par_id), CONSTRAINT fk_gp_kids_par FOREIGN KEY (par_id) REFERENCES gp_pars (id) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE TABLE gp_pars (id INT NOT NULL PRIMARY KEY, gp_id INT NULL, name VARCHAR(32) NULL, KEY k_gp (gp_id), CONSTRAINT fk_gp_pars_gp FOREIGN KEY (gp_id) REFERENCES gp (id) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE VIEW v AS SELECT k.id, p.name, g.name AS gname FROM gp_kids k LEFT JOIN gp_pars p ON p.id = k.par_id LEFT JOIN gp g ON g.id = p.gp_id
-- = Spj build=460c959c5e0755a1 refresh=219eafe17f5eb6b2 chunk-units=c2ba40873a6b7499 units=cac06dba48941efa keys=241b9be6c18e082a hop=85096b5684076b9a
CREATE VIEW v AS SELECT p.gp_id, COUNT(k.id) AS n FROM gp_pars p LEFT JOIN gp_kids k ON k.par_id = p.id GROUP BY p.gp_id
-- = Grouped build=2629e56e4df3056c refresh=bd1539cc4f3248df chunk-units=d7cdd993bc4c4dcc units=32276f8207b5dff9 lookup=7207be0ebb9e9479 hop=c6abc45420e9b01b
CREATE VIEW v AS SELECT k.id, p.name FROM sn_kids k JOIN sn_pars p ON p.id = k.par_id
-- = Spj build=31e950ddf07dbe61 refresh=c4d0b856aeffe70f chunk-units=c4b59a54de849e88 units=ca66c020cfb049c9 keys=2dcdaeea6a7e595e hop=b264d4f6ea120575
CREATE VIEW v AS SELECT o.id FROM c_orders o WHERE EXISTS (SELECT 1 FROM c_kids k WHERE k.qty = o.kid_id - 4)
-- = Full("EXISTS subquery over `c_kids`: the units a cascade from `c_pars` changes are not known") full=cd6ef52b90ca50dc
CREATE VIEW v AS SELECT p.active, COUNT(*) AS n FROM c_pars p WHERE EXISTS (SELECT 1 FROM c_kids k WHERE k.par_id = p.id) GROUP BY p.active
-- = Full("EXISTS subquery over `c_kids`: the units a cascade from `c_pars` changes are not known") full=62ce16faca5233d1
CREATE VIEW v AS SELECT k.id, k.qty, p.name FROM c_kids k LEFT JOIN c_pars p ON p.id = k.par_id AND p.active = 1
-- = Spj build=2f923762376a5f86 refresh=f5bbf62c2979d6e2 chunk-units=236c4ce8fada64cc units=304402f394fcdcda keys=8cfbb8fdaeb013fa hop=fa22a02f671d4502 seed=407b9cc9bca9a176
CREATE VIEW v AS SELECT o.id, k.qty, p.name FROM c_orders o LEFT JOIN c_kids k ON k.id = o.kid_id LEFT JOIN c_pars p ON p.id = k.par_id AND p.active = 1
-- = Spj build=b76c1a032d66b70d refresh=fbb40879265268ec chunk-units=f5efbdda54bed953 units=02130e25615223c2 keys=ff6f656d099cef5e hop=7c7e5f917ecca8f8 seed=407b9cc9bca9a176
CREATE VIEW v AS SELECT k.id, k.par_id, p.name FROM sn_kids k LEFT JOIN sn_pars p ON p.id = k.par_id AND p.active = 1
-- = Spj build=78e26622f66234dd refresh=54933f4d8225b00b chunk-units=4597920863f040b2 units=e771dfde5801dd20 keys=178a2b7902c116f5 hop=b264d4f6ea120575 seed=c45ff6cacd5eb588
CREATE VIEW v AS SELECT k.id, k.par_id, k.qty FROM sn_kids k
-- = Spj build=a86dae8690c20815 refresh=7eb9e95a58f97744 chunk-units=0279d292dcb72939 units=e50075a1671cee0c seed=c45ff6cacd5eb588
CREATE TABLE nodes (id INT NOT NULL PRIMARY KEY, parent_id INT NULL, label VARCHAR(32) NULL, KEY k_parent (parent_id), CONSTRAINT fk_nodes_parent FOREIGN KEY (parent_id) REFERENCES nodes (id) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE VIEW v AS SELECT n.id, n.parent_id, n.label FROM nodes n
-- = Spj build=3b7f10509172362a refresh=d9cbc8846cece8d1 chunk-units=0825b6cd5517a561 units=d1aec1586cdb11e9 seed=e3de1b53c582765a
CREATE VIEW v AS SELECT n.id, n.label, p.label AS plabel FROM nodes n LEFT JOIN nodes p ON p.id = n.parent_id
-- = Spj build=655aa8cb480872aa refresh=75bae6a2ed262cad chunk-units=e61eecabe587b2dc units=486e349e2d9908ec keys=e632cecc744b150a hop=571d872e0ef614e3 seed=38785d423a30013e
-- tests/cte/semi_joins.rs
CREATE TABLE c_t (id INT NOT NULL PRIMARY KEY, dt DATETIME NOT NULL, ts TIMESTAMP NULL)
CREATE TABLE k_ts (id INT NOT NULL PRIMARY KEY, k TIMESTAMP NOT NULL, v INT NULL, UNIQUE KEY u_k (k))
CREATE VIEW v AS SELECT c.id FROM c_t c WHERE c.dt IN (SELECT s.k FROM k_ts s)
-- = Spj build=af37227f4cbf96a3 refresh=bdea92dbb8646f4f chunk-units=32903bc81190b665 units=5dcd2679b21d3e70 lookup=34861b5252fda73e
CREATE VIEW v AS SELECT c.id FROM c_t c WHERE EXISTS (SELECT 1 FROM k_ts s WHERE s.k = c.dt)
-- = Spj build=38a652d4efbb64b9 refresh=c1ce4fe06a58b76b chunk-units=c1ab1d407b167d7e units=8f0065db6f8f2897 lookup=34861b5252fda73e
CREATE VIEW v AS SELECT c.id FROM c_t c WHERE c.ts IN (SELECT s.k FROM k_ts s)
-- = Spj build=1ca94e907b483f16 refresh=760fc28fe27adf2d chunk-units=84c58e3953f197bc units=3fd4fdf17f806474 lookup=1dca4305de38e311
CREATE TABLE k_dt (id INT NOT NULL PRIMARY KEY, k DATETIME NOT NULL, v INT NULL, UNIQUE KEY u_k (k))
CREATE VIEW v AS SELECT c.id FROM c_t c WHERE c.ts IN (SELECT s.k FROM k_dt s)
-- = Spj build=ac2f0b53c3767ac6 refresh=f0e3980256cedff9 chunk-units=9014d130a629609c units=208902802952890f lookup=06b0054225912989
CREATE VIEW v AS SELECT c.id FROM c_t c WHERE c.dt IN (SELECT s.k FROM k_dt s)
-- = Spj build=c6d68e0444fb7ce8 refresh=d41f5716b69b056e chunk-units=b8e71b275782de10 units=7da32d4564a76fdd keys=870027ba451cda9b hop=9003a46e6b223243
CREATE TABLE c (id INT NOT NULL PRIMARY KEY, num INT NOT NULL, name VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL, ref INT NULL)
CREATE TABLE s_comp (id INT NOT NULL PRIMARY KEY, a INT NOT NULL, b VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL, v INT NULL, UNIQUE KEY u_ab (a, b))
CREATE VIEW v AS SELECT c.id FROM c WHERE (c.num, c.name) IN (SELECT s.a, s.b FROM s_comp s)
-- = Spj build=4bc279e2a8a0b250 refresh=96fd5b786ffc601a chunk-units=e3416c55cddff35c units=4700953219649c68 keys=5d20a529b6f1e3fc hop=bbbda6731b8359d0
CREATE TABLE c_link (id INT NOT NULL PRIMARY KEY, c_id INT NOT NULL, num INT NOT NULL)
CREATE TABLE s_str (id INT NOT NULL PRIMARY KEY, code VARCHAR(10) NOT NULL, v INT NULL, UNIQUE KEY u_code (code))
CREATE VIEW v AS SELECT c.id FROM c JOIN c_link l ON l.c_id = c.id WHERE l.num IN (SELECT s.code FROM s_str s)
-- = Spj build=312c0fed9dabcb34 refresh=b0245ae1ae9a672c chunk-units=57255817e216c132 units=0db2eddfd0f8bba0 lookup=2bea22ada06d8237
-- tests/cte/virtuals.rs
CREATE TABLE g1 (id INT NOT NULL PRIMARY KEY, a INT NOT NULL, b INT NULL, name VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NULL, dt DATETIME NULL, dt6 DATETIME(6) NULL, doc JSON NULL, gi INT AS (a / 3) VIRTUAL, gd DECIMAL(6,1) AS (a / 3) VIRTUAL, gs INT AS (a / 3) STORED, gbin VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin AS (name) VIRTUAL, gdate DATE AS (dt) VIRTUAL, gdate6 DATE AS (dt6) VIRTUAL, gchain INT AS (gi * 10) VIRTUAL, gsum INT AS (a + IFNULL(b, 0)) VIRTUAL, gsc INT AS (gsum * 10) VIRTUAL, jname VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin AS (JSON_UNQUOTE(JSON_EXTRACT(doc, '$.name'))) VIRTUAL)
CREATE VIEW v AS SELECT id, gi FROM g1
-- = Spj build=361231484724a38e refresh=7af282431b768129 chunk-units=2739fc037c221239 units=7f8a318557843ef7
CREATE VIEW v AS SELECT id, a FROM g1 WHERE gi = 0
-- = Spj build=1179b75968201508 refresh=b91e64214e3a86ed chunk-units=f7fa9672ffe98a6c units=9017994e54f561ab
CREATE VIEW v AS SELECT gi, COUNT(*) AS n FROM g1 GROUP BY gi
-- = Grouped build=d65e004be83e7448 refresh=09c5e9a6385b63ce chunk-units=510c1932b874fc76 units=2abb58c61ef656d3 lookup=dbcdea263575ef3c
CREATE VIEW v AS SELECT id, gd FROM g1
-- = Spj build=72788401a8844c86 refresh=d6a55f012d9381a5 chunk-units=2739fc037c221239 units=7f8a318557843ef7
CREATE VIEW v AS SELECT gbin, COUNT(*) AS n FROM g1 GROUP BY gbin
-- = Grouped build=a5997e54a52e3f65 refresh=7c806a18fceee589 chunk-units=f9039e5682baa4c4 units=a09fc2b0d6a2e13b lookup=03ce8ee41025b7e5
CREATE VIEW v AS SELECT DISTINCT gbin FROM g1
-- = Grouped build=3091d2b3587fa74b refresh=7905f189d3223e59 chunk-units=4af029e870c87355 units=8f1aa94c36f3ec10 lookup=03ce8ee41025b7e5
CREATE VIEW v AS SELECT id FROM g1 WHERE gdate = '2026-01-01'
-- = Spj build=1e30f946cfca6a7d refresh=6a4684205fce2e28 chunk-units=c6305ec129c3ff58 units=eb0b6687c9886b6d
CREATE VIEW v AS SELECT gdate, COUNT(*) AS n FROM g1 GROUP BY gdate
-- = Grouped build=8f6dabd34d9ca14e refresh=7dc66490242f136a chunk-units=6cc977c919884fac units=3c24afa20f5c0a55 lookup=febd71f38708e119
CREATE VIEW v AS SELECT gdate6, COUNT(*) AS n FROM g1 GROUP BY gdate6
-- = Grouped build=da56117b3599a522 refresh=1923b4fbd50f2916 chunk-units=f182599d98573aef units=a4cce3108516d999 lookup=d518c9edfd5bb8f6
CREATE TABLE r (id INT NOT NULL PRIMARY KEY, w INT NULL)
CREATE VIEW v AS SELECT r.id, g.id AS gid FROM r JOIN g1 g ON g.gi = r.w
-- = Spj build=1732a3201cb6eb94 refresh=81cf40ce8bc3ea11 chunk-units=a04a3f59f6189c1d units=8d698c2cb5fd54b3 keys=3a32605ea7990538
CREATE VIEW v AS SELECT id, gi FROM g1 ORDER BY gi DESC, id LIMIT 2
-- = Global build=130daf3255664bde
CREATE VIEW v AS SELECT id, gs FROM g1 WHERE gs >= 1
-- = Spj build=422ebec2d84b202d refresh=0f5d3e95858f236e chunk-units=ac26bc7a0a0fade5 units=388a8fb52d648062
CREATE VIEW v AS SELECT gsc, COUNT(*) AS n FROM g1 GROUP BY gsc
-- = Grouped build=56b92103c9c1b318 refresh=cc42931c3b8d77cd chunk-units=dc91bd6312dec6e7 units=c5fa8496aac59e17 lookup=a23e0bfaabb84377
CREATE VIEW v AS SELECT id, SUM(a) OVER (PARTITION BY gsum) AS s FROM g1
-- = Grouped build=da76f19aa4467be1 refresh=a60b17f4f93a83cb chunk-units=bc1ca40298d3f3e2 units=930c5bdcca22633c lookup=896896bf48bf121c
CREATE VIEW v AS SELECT r.id, r.w FROM r WHERE r.w IN (SELECT g.gsum FROM g1 g)
-- = Spj build=765640dce73b52da refresh=4db506648ae5bce2 chunk-units=1fab05ee264f398a units=47164ac5b9215041 lookup=344b29dd6e5a8ef6
CREATE VIEW v AS SELECT r.id, r.w FROM r WHERE EXISTS (SELECT 1 FROM g1 g WHERE g.gsum = r.w)
-- = Spj build=ffde1615fc5dc251 refresh=4a4a6a6fc715fd4c chunk-units=0389181c08cc4b58 units=77e2771da40b8381 lookup=344b29dd6e5a8ef6
CREATE VIEW v AS SELECT r.id, r.w FROM r WHERE r.w NOT IN (SELECT g.gsum FROM g1 g)
-- = Spj build=52f92f9f1e0b2e02 refresh=649ba6e41a5e49bc chunk-units=c2f19f7732ffc3a9 units=020bbb642eb05741 lookup=4ee8f131edc303fa
CREATE VIEW v AS SELECT gsum, COUNT(*) AS n FROM g1 GROUP BY gsum
-- = Grouped build=bbdcc9561e11c4a9 refresh=09df3f292cb48cf9 chunk-units=bdd47de0fb878153 units=bc72f0bf30107415 lookup=896896bf48bf121c
CREATE VIEW v AS SELECT jname, COUNT(*) AS n FROM g1 GROUP BY jname
-- = Grouped build=cae0366b46e52ad9 refresh=cba82c13ecef27fa chunk-units=e15818654189c559 units=55c1d67add3fc2f4 lookup=e1967e02e0b4e306
CREATE TABLE vu (id INT NOT NULL PRIMARY KEY, u BIGINT UNSIGNED NULL, cat INT NULL, gi INT AS (u) VIRTUAL, giu INT UNSIGNED AS (u) VIRTUAL, gb BIGINT AS (u) VIRTUAL, gsum INT AS (u + 0) VIRTUAL)
CREATE VIEW v AS SELECT id, gi, giu, gb, gsum FROM vu
-- = Spj build=1c5d0e2072fe6585 refresh=aff346a28c77b761 chunk-units=0a2ff950a9ee0320 units=e00a2ecf042e0501
CREATE VIEW v AS SELECT id FROM vu WHERE gi = 2147483647
-- = Spj build=c8da55febc31823d refresh=240a996b327e1cb9 chunk-units=83d7611c03fb7ab7 units=c02a2d12c85278d0
CREATE VIEW v AS SELECT gi, COUNT(*) AS n FROM vu GROUP BY gi
-- = Grouped build=a8e667efaba35e15 refresh=372cc141dde9256b chunk-units=9297a0655db12c98 units=63980345c7f54e8f lookup=b9f059e80e4c061d
CREATE VIEW v AS SELECT cat, SUM(gb) AS s, MIN(giu) AS m FROM vu GROUP BY cat
-- = Grouped build=c7bfb4282402ca6b refresh=6c17da4e572ddcfd chunk-units=6a9d0250c59f7dc6 units=d9484d1d84e39061
CREATE TABLE vd (id INT NOT NULL PRIMARY KEY, dbl DOUBLE NULL, gr INT AS (ROUND(dbl, 1)) VIRTUAL, gn BIGINT AS (-dbl) VIRTUAL, gm INT AS (dbl * 2) VIRTUAL)
CREATE VIEW v AS SELECT id, gr FROM vd
-- = Spj build=92eeea2139041d56 refresh=e4cfac0e389aa6ca chunk-units=595acfc458a681b5 units=6b776316cbfde0c1
CREATE VIEW v AS SELECT id, gn FROM vd
-- = Spj build=d8b9a1173cbad0fa refresh=37f16ffa399955b0 chunk-units=595acfc458a681b5 units=6b776316cbfde0c1
CREATE VIEW v AS SELECT gm, COUNT(*) AS n FROM vd GROUP BY gm
-- = Grouped build=0e727380e8d5e706 refresh=61279fc89f4d29d9 chunk-units=8beb0428b8a00d29 units=6c73be6c7a309d05 lookup=e92d90804dab7c31
CREATE TABLE vg (id INT NOT NULL PRIMARY KEY, a BIGINT NULL, h0 BIGINT AS (a) VIRTUAL, h1 BIGINT AS (GREATEST(h0, h0, h0, h0, h0, h0, h0, h0)) VIRTUAL, h2 BIGINT AS (GREATEST(h1, h1, h1, h1, h1, h1, h1, h1)) VIRTUAL, h3 BIGINT AS (GREATEST(h2, h2, h2, h2, h2, h2, h2, h2)) VIRTUAL, h4 BIGINT AS (GREATEST(h3, h3, h3, h3, h3, h3, h3, h3)) VIRTUAL, h5 BIGINT AS (GREATEST(h4, h4, h4, h4, h4, h4, h4, h4)) VIRTUAL, h6 BIGINT AS (GREATEST(h5, h5, h5, h5, h5, h5, h5, h5)) VIRTUAL)
CREATE VIEW v AS SELECT id, h2 FROM vg
-- = Spj build=fa593e2476fe3852 refresh=839e642541e8be74 chunk-units=a6642ac09d8038e6 units=2b7f268763739049
CREATE VIEW v AS SELECT id, h6 FROM vg
-- = Full("VIRTUAL generated column `vg`.`h6` expands to more than 256 references (budget 256): its nested VIRTUAL columns are copied per reference") full=bcda347d1d6967b4
-- tests/ddl.rs
CREATE TABLE item (id INT PRIMARY KEY, eid INT NULL, hid VARCHAR(10) NULL INVISIBLE, attr VARCHAR(10) NULL)
CREATE VIEW v AS SELECT * FROM item
-- = Spj build=447f2d9200d0697a refresh=c8b69fded22dcdf1 chunk-units=411b777f1b389154 units=36fc2296497f35ae
CREATE TABLE c (id INT PRIMARY KEY, pid INT, num INT, name VARCHAR(20), b VARCHAR(20) COLLATE utf8mb4_bin, ref INT, ts TIMESTAMP, dt DATETIME, big BIGINT UNSIGNED)
CREATE TABLE gen_part (id INT PRIMARY KEY, a INT NULL, g INT AS (a + 1) VIRTUAL, c INT NULL)
CREATE VIEW v AS SELECT id, g, c FROM gen_part
-- = Spj build=fda6187e042fae12 refresh=fe9055d6b9d20f16 chunk-units=14ab765afa04527f units=13ed8a0f821eec38
-- tests/efficiency.rs
CREATE VIEW v AS SELECT o.id, o.status, i.line_no, i.qty, i.price, pay.id AS pay_id, pay.amount␊                 FROM orders o LEFT JOIN order_items i ON i.order_id = o.id LEFT JOIN payments pay ON pay.order_id = o.id
-- = Spj build=c0f8af868e97870c refresh=dfd0457d284abf44 chunk-units=c87067cea9094df0 units=29af1b74b2a79f93
CREATE VIEW v AS SELECT o.id, COUNT(i.line_no) AS n_lines, SUM(i.qty * i.price) AS total␊                 FROM orders o JOIN order_items i ON i.order_id = o.id GROUP BY o.id
-- = Grouped build=890c99fe3fc174f5 refresh=a8e316798f7fcf0c chunk-units=723a413b5c4107f0 units=32d4f91cbeba1492
CREATE VIEW v AS SELECT id, sku, price FROM products WHERE price > 0
-- = Spj build=7d17bd378912fa6c refresh=7344495587c5acaf chunk-units=5795474977f32793 units=0dbf318c61f16d48
CREATE VIEW v AS SELECT id, UPPER(name) AS uname, price * 2 AS dbl FROM products
-- = Spj build=3432aded87203c3a refresh=864fd96eab5b3c42 chunk-units=04a5a55f99faa9e9 units=6e4eb3e03b8fb87f
CREATE VIEW v AS SELECT category, COUNT(*) AS n, SUM(price) AS total FROM products GROUP BY category
-- = Grouped build=bc1f9bbecb15521c refresh=1da9b2461dd3fbd2 chunk-units=ec580fffaf5e8f8c units=501d6a3ea4c58b32
CREATE VIEW v AS SELECT COUNT(*) AS n, MAX(price) AS max_price, SUM(price) AS total FROM products
-- = Global build=f696b8d79e125af4
CREATE VIEW v AS SELECT p.id, MAX(p.price) AS price, SUM(inv.qty) AS qty FROM products p LEFT JOIN inventory inv ON inv.product_id = p.id GROUP BY p.id
-- = Grouped build=be99605344b45057 refresh=46c461b4a209b250 chunk-units=44c57256a2c5f164 units=992a50f6253c04c6
CREATE VIEW v AS SELECT id, sku FROM products WHERE price > 5
-- = Spj build=f04780efb64c081a refresh=bce0bc56e906b5a4 chunk-units=c3006eaa89a37b9c units=723d383eadda0f5e
CREATE VIEW v AS SELECT category, COUNT(*) AS n FROM products GROUP BY category
-- = Grouped build=3cc395c4a51da50f refresh=38fe2b5636fb1ed4 chunk-units=d369291560622b42 units=d957c76a092406d4
CREATE VIEW v AS SELECT active, COUNT(*) AS n FROM products GROUP BY active
-- = Grouped build=7f1bea635d9b8e95 refresh=d2645e7af6a90654 chunk-units=ebb136f7492dfb0b units=26938ab030503a17
CREATE VIEW v AS SELECT DISTINCT method, status FROM payments WHERE NOW() > '2000-01-01'
-- = Full("non-deterministic function NOW") full=442ca3878d2a78ca
CREATE VIEW v AS SELECT customer_id, kind, amount FROM events_log WHERE amount > 50 AND NOW() > '2000-01-01'
-- = Full("non-deterministic function NOW") full=45811bc079baea14
-- tests/exclusive.rs
CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, status VARCHAR(10) NOT NULL)
CREATE VIEW v AS SELECT grp, COUNT(*) AS n FROM entities GROUP BY grp
-- = Grouped build=97eaf33f4b65f488 refresh=62cc7a7b26a5de1b chunk-units=89a6d19444e6f9f1 units=74ee2422610cab3c
CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, status VARCHAR(10) NOT NULL, note VARCHAR(1000) NULL)
CREATE VIEW v AS SELECT COUNT(*) FROM items WHERE id = 987654
-- = Global build=e9d5c3edf7f2adb9
-- tests/harness_selftest.rs
CREATE TABLE t (id INT PRIMARY KEY)
CREATE VIEW v AS SELECT id FROM t
-- = Spj build=c9f44200b32f51a4 refresh=b768d5d48390f52e chunk-units=757b1bcc08b56208 units=7be5af64387a45a5
CREATE TABLE entity (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL)
CREATE VIEW v AS SELECT COUNT(*) FROM entity
-- = Global build=55b76f6c79757969
CREATE VIEW v AS SELECT GROUP_CONCAT(name ORDER BY id) FROM entity
-- = Global build=9b68fe6767612ec2
CREATE TABLE items (id BIGINT PRIMARY KEY, qty INT NOT NULL, kind VARCHAR(16) NOT NULL)
CREATE VIEW items_big AS SELECT id, qty FROM items WHERE qty > 100
-- = Spj build=549c966d39529b4f refresh=c0148f00a8b611a1 chunk-units=2a3953f4a4be94d5 units=d789fdf0481dbc31
CREATE TABLE t (id INT PRIMARY KEY, g INT, v INT)
CREATE VIEW v_sum AS SELECT g, SUM(v) AS s FROM t GROUP BY g
-- = Grouped build=fd72e9c764f8f859 refresh=7a3dee6576c8b5a9 chunk-units=efec9da272b37554 units=c2e27edfe56c730b
-- tests/health.rs
CREATE TABLE t (id INT PRIMARY KEY, g INT NOT NULL, v INT NOT NULL)
CREATE VIEW v_sum AS SELECT g, SUM(v) AS s, COUNT(*) AS n FROM t GROUP BY g
-- = Grouped build=6358b5f9efec59f0 refresh=1dcd4d0a9bd22183 chunk-units=1425f04a8a1332d0 units=26e5ba9aed7d5cb1
CREATE TABLE entity (id BIGINT PRIMARY KEY, grp INT NOT NULL, val BIGINT NOT NULL)
CREATE VIEW v AS SELECT grp, SUM(val) AS total, COUNT(*) AS n FROM entity GROUP BY grp
-- = Grouped build=9bdf9358cfb0f49c refresh=f9c007d73ea85449 chunk-units=fe5e28aaaf56411e units=a982058eabdd40bf
CREATE VIEW v AS SELECT grp, SUM(val), COUNT(*) FROM entity GROUP BY grp ORDER BY grp
-- = Grouped build=8d12734b38419f17 refresh=072a90abd0f19861 chunk-units=8b571acd27f6170e units=227eb39666391c11
CREATE VIEW v AS SELECT grp, MAX(val) AS mx FROM entity WHERE /*hold_reader*/ 1=1 GROUP BY grp
-- = Grouped build=42a90450cf69f37f refresh=68c29886c0fe3b0d chunk-units=096f15ca1e230746 units=e3c46a40d7567339
CREATE VIEW v AS SELECT grp, MAX(val) AS mx FROM entity WHERE /*alert_hold*/ 1=1 GROUP BY grp
-- = Grouped build=42a90450cf69f37f refresh=68c29886c0fe3b0d chunk-units=096f15ca1e230746 units=e3c46a40d7567339
-- tests/indexes.rs
CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)
CREATE VIEW v AS SELECT id, name FROM entities
-- = Spj build=9ecc7b41b5845bb5 refresh=d67b91fbaaa53bdf chunk-units=48775d682004f061 units=00cdf40f25e2f724
CREATE TABLE items (id INT PRIMARY KEY, owner_id INT NOT NULL, amount DECIMAL(10,2) NOT NULL, name VARCHAR(2000) NOT NULL DEFAULT 'x')
CREATE VIEW v AS SELECT e.id AS id, e.name AS name, i.amount AS amount FROM entities e JOIN items i ON i.owner_id = e.id
-- = Spj build=ddac78cab779c457 refresh=4e313e7c5ffac6d2 chunk-units=70d3f042a6312a23 units=1f51811207b60cf9
CREATE VIEW v AS SELECT owner_id FROM items GROUP BY owner_id ORDER BY owner_id
-- = Grouped build=3984d930c39a1568 refresh=dab59214295cae13 chunk-units=bdce2ad02a1a6792 units=80de084798775352
CREATE VIEW v AS SELECT owner_id, SUM(amount), COUNT(*) FROM items GROUP BY owner_id ORDER BY owner_id
-- = Grouped build=bddef513c485396a refresh=ab475214d7eb79de chunk-units=3d17b1482381de6b units=8ebb5d70b49f24bf
CREATE VIEW v AS SELECT owner_id, SUM(amount) AS total, COUNT(*) AS n, MAX(name) AS name FROM items GROUP BY owner_id
-- = Grouped build=5d1821c2a58d64b1 refresh=62d2453433d96a8c chunk-units=ed623eca9d42c38c units=e8db02c605b67768
CREATE TABLE children (id INT PRIMARY KEY, parent_id INT NOT NULL, note VARCHAR(16) NOT NULL, KEY (parent_id))
CREATE TABLE parents (id INT PRIMARY KEY, code VARCHAR(16) NOT NULL, part INT NOT NULL, addr_id INT NULL, UNIQUE KEY (code, part))
CREATE VIEW v AS SELECT p.id AS id, p.code AS code, p.part AS part, c.note AS j FROM parents p LEFT JOIN children c ON c.parent_id = p.id
-- = Spj build=db266ba008cf12da refresh=1472aa2d4c349f49 chunk-units=3e69c0e1fd908d39 units=fe7e5ecf6274e52d
CREATE TABLE addrs (id INT PRIMARY KEY, city VARCHAR(16) NOT NULL)
CREATE VIEW v AS SELECT p.id AS id, p.code AS code, p.part AS part, a.city AS j FROM parents p LEFT JOIN addrs a ON a.id = p.addr_id
-- = Spj build=a21c82be12aae14b refresh=4335b0f7aa57df9e chunk-units=2d0649c3556b195c units=de1567f93aa8de52 keys=f6973612b0b6850d hop=e6f4254dcb0142c1
CREATE TABLE parents (id INT PRIMARY KEY, code VARCHAR(16) NOT NULL, part INT NOT NULL, sku VARCHAR(16) NULL, ts TIMESTAMP(6) NULL DEFAULT NULL, doc JSON, addr_id INT NOT NULL)
CREATE VIEW v AS SELECT p.id AS id, p.code AS code, p.part AS part, p.sku AS sku, a.city AS j FROM parents p LEFT JOIN addrs a ON a.id = p.addr_id
-- = Spj build=6ba83f275b363950 refresh=00a6d65367987c5f chunk-units=2d0649c3556b195c units=de1567f93aa8de52 keys=f6973612b0b6850d hop=e6f4254dcb0142c1
CREATE VIEW v AS SELECT p.id AS id, p.code AS code, p.part AS part, p.sku AS sku, c.note AS j FROM parents p LEFT JOIN children c ON c.parent_id = p.id
-- = Spj build=5d2fbe99d9770ae9 refresh=c7f7c5868ef02839 chunk-units=3e69c0e1fd908d39 units=fe7e5ecf6274e52d
CREATE VIEW v AS SELECT p.id AS id, p.code AS code, p.ts AS ts, p.sku AS sku, p.doc AS doc, c.note AS j FROM parents p LEFT JOIN children c ON c.parent_id = p.id
-- = Spj build=0fda48a933b1eb93 refresh=51edb78654c18ed0 chunk-units=3e69c0e1fd908d39 units=fe7e5ecf6274e52d
CREATE VIEW v AS SELECT p.id, p.code, p.part, p.sku, a.city FROM parents p LEFT JOIN addrs a ON a.id = p.addr_id ORDER BY p.id
-- = Spj build=6a18927dff7a04b7 refresh=9b354796b04b8a70 chunk-units=2d0649c3556b195c units=de1567f93aa8de52 keys=f6973612b0b6850d hop=e6f4254dcb0142c1
CREATE VIEW v AS SELECT p.id, p.code, p.part, p.sku, c.note FROM parents p LEFT JOIN children c ON c.parent_id = p.id ORDER BY p.id
-- = Spj build=147f74cdbb44d90f refresh=68844b7d79837538 chunk-units=3e69c0e1fd908d39 units=fe7e5ecf6274e52d
CREATE TABLE entities (id VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci PRIMARY KEY, grp INT NOT NULL, status VARCHAR(10) NOT NULL)
CREATE VIEW v AS SELECT id FROM entities ORDER BY id
-- = Spj build=d7bafbe54f3edf3a refresh=2e9a9d6a895acc74 chunk-units=48775d682004f061 units=00cdf40f25e2f724
CREATE VIEW v AS SELECT id, amount FROM items
-- = Spj build=9d2774c09f06fbe3 refresh=f96e8c0c045f2b05 chunk-units=3277b33a78f62469 units=b1355ed87f02b2de
CREATE TABLE items (id INT PRIMARY KEY, owner_id INT NOT NULL, amount DECIMAL(10,2) NOT NULL)
CREATE VIEW v AS SELECT owner_id, amount, COUNT(*) AS total FROM items GROUP BY owner_id, amount
-- = Grouped build=0704374a19fef315 refresh=a4c133efe01a03c7 chunk-units=a26b13832144b931 units=e44b3ea432418907
CREATE TABLE items (id INT PRIMARY KEY, owner_id INT NOT NULL, n INT NOT NULL, body VARCHAR(64) NOT NULL DEFAULT '')
CREATE VIEW v AS SELECT id, owner_id, n, body FROM items
-- = Spj build=1db8c57c1acf0d7a refresh=7307fb0859010fb7 chunk-units=3277b33a78f62469 units=b1355ed87f02b2de
-- tests/lifecycle.rs
CREATE VIEW v AS SELECT o.id, o.status, o.customer_id, c.name AS customer FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE o.status IN ('new','refunded')
-- = Spj build=3fd1bcffa9184fff refresh=a7ee0c6127021167 chunk-units=65a0b5976242b5ba units=d3e1cadb4f7f1557 keys=9414e2eaaeea189a hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT id, status AS label FROM orders WHERE id % 3 = 0
-- = Spj build=c53fc0096853cdc6 refresh=1e747545e668c9b1 chunk-units=322a4e44c82fba8c units=39ef127f4af145e0
CREATE VIEW orders AS SELECT id FROM customers
-- = Spj build=39b7883280c122cb refresh=9056b9cd63360cfa chunk-units=a3e287a53305fe24 units=405f513325da508d
CREATE VIEW v AS SELECT o.customer_id, SUM(i.qty * i.price) AS revenue FROM orders o JOIN order_items i ON i.order_id = o.id GROUP BY o.customer_id
-- = Grouped build=5a461f1e4f5e367c refresh=b9f273036a8ec9b9 chunk-units=24aae25a28e9e112 units=adc83888be02fd64 lookup=bd367f4175254ad5 hop=4b739aeb4cc4d078
CREATE VIEW v AS SELECT id, status, customer_id FROM orders WHERE status <> 'cancelled'
-- = Spj build=8d98d1a95dcd4fe1 refresh=342309f6c6ff49f3 chunk-units=8d867a3c54d0d1c8 units=f58c6de15ba6e7c5
CREATE VIEW v AS SELECT o.id, o.status, c.name AS customer FROM orders o LEFT JOIN customers c ON c.id = o.customer_id
-- = Spj build=91c98342e1067d5a refresh=db57ca6c3a9d2357 chunk-units=99edd6f53a120c7b units=d45c3b94dfbc0446 keys=6b9d18d2a050d849 hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT id, name FROM customers WHERE id % 2 = 1
-- = Spj build=1096faf92df935e2 refresh=835d1cc81b793133 chunk-units=d1e5a5ac8dc8998f units=0279ccfd9fea6318
CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL)
CREATE VIEW v AS SELECT id, grp FROM entities
-- = Spj build=f132150fbcfb6cc5 refresh=f435b789b0315ee1 chunk-units=48775d682004f061 units=00cdf40f25e2f724
CREATE VIEW v AS SELECT COUNT(*) AS n FROM entities
-- = Global build=f83e6d2ee2329c12
CREATE VIEW v AS SELECT id FROM entities
-- = Spj build=d7bafbe54f3edf3a refresh=2e9a9d6a895acc74 chunk-units=48775d682004f061 units=00cdf40f25e2f724
CREATE VIEW v AS SELECT grp FROM entities
-- = Spj build=741f7e1e418b2a53 refresh=61894c651281abad chunk-units=955935b54937f956 units=35856ecd38ee8751
CREATE TABLE entities (id BIGINT NOT NULL PRIMARY KEY, name VARCHAR(64) NOT NULL)
CREATE TABLE items (id BIGINT NOT NULL PRIMARY KEY, entity_id BIGINT NOT NULL, price INT NOT NULL)
CREATE VIEW v AS SELECT i.id, i.entity_id, i.price FROM items i JOIN entities e ON e.id = i.entity_id WHERE i.price > 0
-- = Spj build=f3a29f0311c26a0d refresh=15653108a107d9c0 chunk-units=b70ef9c4974d6dcd units=f8956099c767a41b keys=fd8a827205827588 hop=234de209f875e827
-- tests/migration.rs
CREATE VIEW v AS SELECT id, status, customer_id FROM orders
-- = Spj build=bea117f52ca25d33 refresh=15d38a61a03d587d chunk-units=903bb4fe2aa98ddc units=7ad9676d729b58a0
CREATE VIEW v AS SELECT o.id, o.status, c.name AS customer, c.tier FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE o.id > 0
-- = Spj build=50bcd823cab6ccc1 refresh=f1dead88a2d95e4b chunk-units=b96df6babe3e26cf units=d093f88824723d37 keys=ac864c75fdf53992 hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT status, COUNT(*) AS n, MAX(created_at) AS latest FROM orders GROUP BY status
-- = Grouped build=6dd79f6cb2cc7a8c refresh=b1b2f0af48e2e8f9 chunk-units=d3a30df2c79d9d33 units=56294382283be787
CREATE VIEW v AS SELECT DISTINCT status, customer_id FROM orders
-- = Grouped build=16f85e1c19c82406 refresh=f332616a30eb84f8 chunk-units=9df2042e182576c9 units=1ae122c7f9080230
CREATE VIEW v AS SELECT DISTINCT status, customer_id FROM orders WHERE status <> 'refunded'
-- = Grouped build=ae41ce7f84ee3609 refresh=feb06c9c6b0743ee chunk-units=03b985f4b8c0f135 units=c5f708e398557237
CREATE VIEW v AS SELECT id, status, customer_id FROM orders WHERE status <> 'zzz'
-- = Spj build=0a90cd9127c958c7 refresh=2a744194138283a9 chunk-units=6f13638a61b22234 units=04eddef9ac5b8818
CREATE VIEW v AS SELECT id, status, customer_id FROM orders WHERE id > 0 /*lv-slow-build*/
-- = Spj build=d0490421e1cced57 refresh=ed5215dbdd40a8d5 chunk-units=a491b56c69e040d2 units=1287f30e84f69c7a
CREATE VIEW v AS SELECT o.id, o.status, c.name FROM orders o JOIN customers c ON c.id = o.customer_id
-- = Spj build=e7d3ddd09c21b9b9 refresh=0b096a02246c89cf chunk-units=6b1ad5f432d1178d units=ed8c595b829baa02 keys=2dee7bc28612b26d hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT o.id, o.status, c.name, c.tier FROM orders o JOIN customers c ON c.id = o.customer_id
-- = Spj build=6959835a10ffb79e refresh=96fe180b759a643a chunk-units=6b1ad5f432d1178d units=ed8c595b829baa02 keys=2dee7bc28612b26d hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT id, status, customer_id, created_at FROM orders
-- = Spj build=8210bcf8007e9535 refresh=3f4e02cb6ed5bc5a chunk-units=903bb4fe2aa98ddc units=7ad9676d729b58a0
-- tests/read_endpoint.rs
CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL)
CREATE TABLE links (id INT PRIMARY KEY, entity_id INT NOT NULL, tag VARCHAR(32) NOT NULL)
CREATE VIEW v AS SELECT e.grp AS grp, SUM(e.val) AS total, COUNT(*) AS n FROM entities e JOIN links l ON l.entity_id = e.id GROUP BY e.grp
-- = Grouped build=65dbc18f3618c417 refresh=a78b0d087e382c8c chunk-units=a62b869b8c1981d0 units=352141670c983220 lookup=5c2ea8b37590c37c hop=8e1c5c8f17588e26
CREATE VIEW v AS SELECT id, grp, val FROM entities WHERE val >= 0
-- = Spj build=51b20bd891afb92c refresh=7de10fa43abab364 chunk-units=8dc8fede0b89cbf7 units=470a376adaa8df42
CREATE VIEW v AS SELECT id, entity_id FROM links WHERE entity_id IN (1, 2)
-- = Spj build=b4023dd4f7a79005 refresh=71ff78fc4f26eff8 chunk-units=2c1104d3309035b6 units=2b1bba8bfdf4c85a
CREATE VIEW v AS SELECT COUNT(*) FROM entities
-- = Global build=b8e161c5112b7f0e
-- tests/regressions.rs
CREATE TABLE kids (par_id INT NOT NULL, seq INT NOT NULL, qty INT NOT NULL, PRIMARY KEY (par_id, seq), FOREIGN KEY (par_id) REFERENCES pars (id) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE TABLE pars (id INT PRIMARY KEY, label VARCHAR(20) NOT NULL)
CREATE VIEW v AS SELECT k.par_id, k.seq, k.qty, p.label FROM kids k LEFT JOIN pars p ON p.id = k.par_id AND p.label <> 'zz'
-- = Spj build=4551dfe385dfc3f4 refresh=9e16941240746d14 chunk-units=9569da3e9a7106a2 units=a8373b4cfbdc8195 keys=5b6a9003a8d97ae0 hop=318ac3c96a82c30d seed=2c6fa819f2b90bb9
-- tests/regressions/availability.rs
CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, status VARCHAR(10) NOT NULL)
CREATE VIEW v AS SELECT id, grp, status FROM entities
-- = Spj build=2f6ef7fbf19cb084 refresh=6a2baf5deb20726c chunk-units=48775d682004f061 units=00cdf40f25e2f724
CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL)
CREATE VIEW v AS SELECT id, grp, val FROM items
-- = Spj build=0502771e50988df8 refresh=f3e341967eb11514 chunk-units=3277b33a78f62469 units=b1355ed87f02b2de
CREATE VIEW v AS SELECT grp, SUM(val) AS s FROM items /*xa_build*/ GROUP BY grp
-- = Grouped build=9c64e94c32505978 refresh=caf81636f284a9b3 chunk-units=a73a8327034405c2 units=68a2c58dbef8f181
CREATE VIEW v AS SELECT grp, COUNT(*) AS n, SUM(id) AS s FROM entities GROUP BY grp
-- = Grouped build=1e31b28804ef71ca refresh=ce653fa22809d502 chunk-units=51894a86797f4446 units=d1ee128eef186864
CREATE TABLE links (id INT PRIMARY KEY, ref_id INT NOT NULL, tag VARCHAR(10) NOT NULL)
CREATE VIEW v AS SELECT e.id, e.status, l.tag FROM entities e JOIN links l ON l.ref_id = e.id
-- = Spj build=47aa14352606e48f refresh=c9055de791b317ef chunk-units=ea164f631bcad321 units=084bb693beffee25
CREATE VIEW v AS SELECT l.tag, COUNT(*) AS n FROM links l JOIN entities e ON e.id = l.ref_id WHERE e.status = 'new' GROUP BY l.tag
-- = Grouped build=6d0f41d8abfdf9a0 refresh=d78066acc6b83c94 chunk-units=4060c2a5350e66d0 units=cbbe1f6526d76762 lookup=00bd63704821864b hop=c0c34a36e77d03bb
CREATE VIEW v AS SELECT id, status FROM entities
-- = Spj build=37cecf5d7f33b753 refresh=14734f53fcf60829 chunk-units=48775d682004f061 units=00cdf40f25e2f724
CREATE TABLE no_such_c (id INT PRIMARY KEY)
CREATE VIEW v AS SELECT id FROM no_such_c
-- = Spj build=eb93e8ff6146d041 refresh=790dd889048c1817 chunk-units=e439c7e0b274493a units=f81b15fb754af3c9
CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT NOT NULL, status VARCHAR(10) NOT NULL)
CREATE VIEW v AS SELECT customer_id, COUNT(*) AS n FROM orders WHERE status = "paid" GROUP BY customer_id
-- = Grouped build=e102b7d9f6b30ae7 refresh=62857ced133f0f2a chunk-units=3292587cabdbfccb units=dcd70304e5a8ca70
CREATE VIEW v AS SELECT customer_id, COUNT(*) FROM orders WHERE status = 'paid' GROUP BY customer_id ORDER BY 1
-- = Grouped build=20e964334b0b868f refresh=ad1f880ed9bc01a0 chunk-units=ab9fc6e7db318a21 units=60e2b602c181bbb5
-- tests/regressions/builds.rs
CREATE TABLE items (id INT AUTO_INCREMENT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL)
CREATE VIEW v AS SELECT id, grp, val FROM items /*long_build*/
-- = Spj build=0502771e50988df8 refresh=f3e341967eb11514 chunk-units=3277b33a78f62469 units=b1355ed87f02b2de
CREATE TABLE c (id INT PRIMARY KEY, ref INT NULL)
CREATE TABLE o (id INT PRIMARY KEY, customer_id INT NULL)
CREATE TABLE p (id INT PRIMARY KEY, order_id INT NULL, amount DECIMAL(10,2) NULL)
CREATE VIEW v AS SELECT c.id FROM c WHERE (c.ref NOT IN (SELECT o.customer_id FROM o, p WHERE p.order_id = o.id AND p.amount > 400)) AND c.id IN (1,2,5) ORDER BY c.id
-- = Full("subquery") full=586578362fa6e074
CREATE VIEW v AS SELECT c.id, c.ref FROM c WHERE c.ref NOT IN (SELECT o.customer_id FROM o, p WHERE p.order_id = o.id AND p.amount > 400)
-- = Spj build=255271268e7bbe24 refresh=f57e7d4bcf8cf379 chunk-units=f855345065309c54 units=d598874a7dafd6d4 lookup=30c0d8de3d9fb194 combination=811a2421afcf20dc
CREATE TABLE s_nopk (code INT NULL, v INT NULL, UNIQUE KEY u_code (code))
CREATE VIEW v AS SELECT n.code, SUM(n.v) AS s FROM s_nopk n GROUP BY n.code
-- = Grouped build=a988db13c662b42b refresh=e5cbddc44e111a75 chunk-units=24ef7881216548c2 units=e031c45c9ab4b6c9
CREATE TABLE s_nokey (code INT NULL, v INT NULL)
CREATE VIEW v AS SELECT n.code, SUM(n.v) AS s FROM s_nokey n GROUP BY n.code
-- = Grouped build=3f146e653b17a32f refresh=d89879bcab03be09 chunk-units=ec783726a08b3d38 units=9d6633f332328080
CREATE VIEW v AS SELECT COUNT(*) FROM s_nopk WHERE (code) IS NULL
-- = Global build=5cc4d75bbae5b93f
CREATE TABLE fl_child (pid INT NOT NULL, grp INT NOT NULL, v INT NOT NULL, FOREIGN KEY (pid) REFERENCES fl_parent (id) ON DELETE CASCADE)
CREATE TABLE fl_parent (id INT PRIMARY KEY, label VARCHAR(10) NOT NULL)
CREATE VIEW v AS SELECT c.grp, COUNT(*) AS n, SUM(c.v) AS s FROM fl_child c GROUP BY c.grp
-- = Grouped build=28bb3c6001c294e4 refresh=a9c441a0c37b19e0 chunk-units=8694b26a68a752d1 units=f5d7f17d1f976536
CREATE TABLE fl_tick (id INT PRIMARY KEY, n INT NOT NULL)
CREATE VIEW v AS SELECT id, n FROM fl_tick
-- = Spj build=37aab0eb267dc461 refresh=2d06abfa58f0ed24 chunk-units=7c0299274d82302b units=a1a07390d0c1b8be
CREATE VIEW v AS SELECT n FROM fl_tick WHERE id = 1
-- = Spj build=454df1332c0460c8 refresh=08744fe1eb9b5404 chunk-units=bfb3bfe3e38f3776 units=9f52bbbc1d4b212b
CREATE TABLE fl_full (k INT PRIMARY KEY, v INT NOT NULL)
CREATE VIEW v AS SELECT k, v FROM fl_full WHERE NOW() > '2000-01-01'
-- = Full("non-deterministic function NOW") full=f14043ac9afaeb27
CREATE VIEW v AS SELECT COUNT(*) FROM fl_child
-- = Global build=d25f10197238566f
CREATE TABLE orders ( id BIGINT NOT NULL PRIMARY KEY, customer_id INT NULL, status ENUM('new','paid','shipped','cancelled','refunded') NOT NULL DEFAULT 'new', created_at DATETIME(6) NOT NULL, shipped_at TIMESTAMP(6) NULL DEFAULT NULL, note VARCHAR(255) NULL, KEY k_customer (customer_id) )
CREATE VIEW v AS SELECT id, customer_id, status FROM orders /*hold_floor*/
-- = Spj build=3516278350f0f399 refresh=18d0a1e65dcdce09 chunk-units=903bb4fe2aa98ddc units=7ad9676d729b58a0
CREATE TABLE fb_gate (id INT PRIMARY KEY, v INT NOT NULL)
CREATE VIEW v AS SELECT id, v FROM fb_gate
-- = Spj build=b57769f2fe20cab7 refresh=ed82aacafdc63e13 chunk-units=6ba6b3b747f48d8a units=99edc05952a93fbb
-- tests/regressions/catchup.rs
CREATE TABLE custs (id INT PRIMARY KEY, reg_id INT NULL, name VARCHAR(20) NOT NULL)
CREATE TABLE regs (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL)
CREATE VIEW v AS SELECT o.id, o.status, c.name AS customer, r.name AS region FROM orders o JOIN custs c ON c.id = o.customer_id JOIN regs r ON r.id = c.reg_id
-- = Spj build=b484929715b59d82 refresh=c7e122a30fc785ce chunk-units=09b807356a9673f4 units=1474c05a5cd84b7d keys=b6bcf70b633f7527 hop=658d83999b46120e
CREATE VIEW v AS SELECT r.name, COUNT(*) AS n FROM orders o JOIN custs c ON c.id = o.customer_id JOIN regs r ON r.id = c.reg_id GROUP BY r.name
-- = Grouped build=48d4dc3e36497dfc refresh=69b863d0d1dbb488 chunk-units=4f3b547ba6666470 units=a0de56f1d333e515 lookup=342c912226b190eb combination=927ec9f1cb7cfb1b hop=9050c8eeb075dab5
CREATE TABLE ev (id INT AUTO_INCREMENT PRIMARY KEY, a INT NOT NULL, b INT NOT NULL)
CREATE VIEW v AS SELECT a, b, COUNT(*) AS n FROM ev GROUP BY a, b
-- = Grouped build=11e26250d1f36a53 refresh=6b92a03f095bbfb5 chunk-units=366a5671f90019fa units=5effc0eb868b919e
CREATE VIEW v AS SELECT DISTINCT status FROM orders WHERE NOW() > '2000-01-01'
-- = Full("non-deterministic function NOW") full=ad887f0d574d987f
CREATE TABLE pays (id INT PRIMARY KEY, order_id INT NULL, amount DECIMAL(10,2) NOT NULL)
CREATE VIEW v AS SELECT r.name, COUNT(*) AS n, SUM(p.amount) AS paid FROM pays p JOIN orders o ON o.id = p.order_id JOIN custs c ON c.id = o.customer_id JOIN regs r ON r.id = c.reg_id GROUP BY r.name
-- = Grouped build=c6513324ecdb086c refresh=3e4c32d2f7de0770 chunk-units=fa4a1475c06fee7f units=eb9c9a197d1b2cca lookup=030e2dcf2ad91f67 combination=b07ec01b20b8f3ce hop=22b3582dc648c3ee
CREATE VIEW v AS SELECT o.id, c.name AS customer, r.name AS region FROM orders o LEFT JOIN custs c ON c.id = o.customer_id LEFT JOIN regs r ON r.id = c.reg_id
-- = Spj build=0792cd5b214dcbac refresh=45677ff816407c53 chunk-units=3693d0694c1f0656 units=dfc47b8ee3d80361 keys=3e6b45b1a9d6751d hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT id, customer_id, status FROM orders WHERE status = 'paid'
-- = Spj build=762d2d842d1000f4 refresh=278a08fac980cb40 chunk-units=f0dd6ebb89418887 units=070fde1e850f95eb
CREATE TABLE grps (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL)
CREATE TABLE pars (id INT PRIMARY KEY, grp_id INT NULL, label VARCHAR(20) NOT NULL, KEY (grp_id), FOREIGN KEY (grp_id) REFERENCES grps (id) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE VIEW v AS SELECT k.par_id, k.seq, k.qty, p.label, g.name AS grp FROM kids k JOIN pars p ON p.id = k.par_id LEFT JOIN grps g ON g.id = p.grp_id
-- = Spj build=9ded3e0ae0b17af8 refresh=212c55e5d24dee34 chunk-units=65fc0a8cd3b9c01c units=da1d9ae987d2798b keys=046a5474a432b896 hop=495e6d822eb77f75
CREATE TABLE tags (status VARCHAR(10) NOT NULL, label VARCHAR(10) NOT NULL, e ENUM('a','b','c') NULL)
CREATE VIEW v AS SELECT o.id, t.label, t.e FROM orders o JOIN tags t ON t.status = o.status
-- = Spj build=fd245ad795b6e79d refresh=03d50c4b280c6b39 chunk-units=d1f906fd5526758a units=0f91a3e531c0e99d keys=6d79ac2cf147e720
CREATE VIEW v AS SELECT o.id, t.label FROM orders o JOIN tags t ON t.status = o.status WHERE t.e + 0 >= 2
-- = Spj build=2686751198925923 refresh=6e00a613865bdb48 chunk-units=bbe8369486e5e62f units=57ccf6a804e8ec7f keys=2299e97488921776
CREATE TABLE payments (id INT PRIMARY KEY, order_id INT NOT NULL, amount DECIMAL(10,2) NOT NULL)
CREATE VIEW v AS SELECT o.id, o.status, p.id AS pay_id, p.amount FROM orders o LEFT JOIN payments p ON p.order_id = o.id
-- = Spj build=75326441535021d2 refresh=71125e8d54c07361 chunk-units=b93f3a2a093ac7b0 units=88c4d5754b6bfd1d
CREATE VIEW v AS SELECT id, name FROM customers
-- = Spj build=f5cdb52418be6e54 refresh=7e64c2ff0a588e30 chunk-units=a3e287a53305fe24 units=405f513325da508d
CREATE TABLE lr_child (pid INT NOT NULL, grp INT NOT NULL, v INT NOT NULL, FOREIGN KEY (pid) REFERENCES lr_parent (id) ON DELETE CASCADE)
CREATE TABLE lr_parent (id INT PRIMARY KEY, label VARCHAR(10) NOT NULL)
CREATE VIEW v AS SELECT c.grp, COUNT(*) AS n, SUM(c.v) AS s FROM lr_child c GROUP BY c.grp
-- = Grouped build=5ced6ffa517871f8 refresh=f9a7c0ad5f68d727 chunk-units=d31a05fec24fc311 units=b8d985d6728b610c
CREATE TABLE ent (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)
CREATE TABLE ent_link (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, pos INT NOT NULL, PRIMARY KEY (gid, eid), FOREIGN KEY (eid) REFERENCES ent (eid) ON DELETE CASCADE ON UPDATE CASCADE, FOREIGN KEY (gid) REFERENCES grp (gid) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE TABLE ent_val (vid BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, eid INT UNSIGNED NOT NULL, aid SMALLINT UNSIGNED NOT NULL, val INT NULL, UNIQUE KEY ent_val_aid (eid, aid), FOREIGN KEY (eid) REFERENCES ent (eid) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE TABLE grp (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)
CREATE VIEW v AS SELECT l.gid, COUNT(*) AS n, SUM(v.val) AS s FROM ent_link l JOIN ent_val v ON v.eid = l.eid AND v.aid = 11 GROUP BY l.gid
-- = Grouped build=28f6ce73756c3da7 refresh=3640bb01c1795a79 chunk-units=d7f5076267d71a8b units=5316bbe51e9a71f1 lookup=e58efc3ad985504b hop=d1ed6bf122c258aa seed=3ecab21f301cc38a
CREATE VIEW v AS SELECT l.gid, l.pos, COUNT(*) AS n, SUM(v.val) AS s FROM ent_link l JOIN ent_val v ON v.eid = l.eid AND v.aid = 11 GROUP BY l.gid, l.pos
-- = Grouped build=46faba7450c38eea refresh=9900a8772058f336 chunk-units=ba822e6c927af40b units=d15e9fd6b83e5376 lookup=66fae7aa4c89395f hop=91ece722dbc4d540 seed=cfbfb8f33c223252
CREATE VIEW v AS SELECT id, customer_id, status FROM orders /*c_stale*/
-- = Spj build=3516278350f0f399 refresh=18d0a1e65dcdce09 chunk-units=903bb4fe2aa98ddc units=7ad9676d729b58a0
CREATE VIEW v AS SELECT id, customer_id, status FROM orders /*c_target*/
-- = Spj build=3516278350f0f399 refresh=18d0a1e65dcdce09 chunk-units=903bb4fe2aa98ddc units=7ad9676d729b58a0
CREATE VIEW v AS SELECT id, customer_id, status FROM orders /*c_transient*/
-- = Spj build=3516278350f0f399 refresh=18d0a1e65dcdce09 chunk-units=903bb4fe2aa98ddc units=7ad9676d729b58a0
CREATE VIEW v AS SELECT o.id, o.status, c.name AS customer FROM orders o JOIN customers c ON c.id = o.customer_id
-- = Spj build=bcc92c877d5a094a refresh=85fb6e631e943e77 chunk-units=6b1ad5f432d1178d units=ed8c595b829baa02 keys=2dee7bc28612b26d hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT o.id, o.status, c.name AS customer FROM orders o JOIN customers c ON c.id = o.customer_id /*c_window*/
-- = Spj build=bcc92c877d5a094a refresh=85fb6e631e943e77 chunk-units=6b1ad5f432d1178d units=ed8c595b829baa02 keys=2dee7bc28612b26d hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT o.id, o.status, c.name AS customer FROM orders o JOIN customers c ON c.id = o.customer_id /*c_resumed*/
-- = Spj build=bcc92c877d5a094a refresh=85fb6e631e943e77 chunk-units=6b1ad5f432d1178d units=ed8c595b829baa02 keys=2dee7bc28612b26d hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT r.name, COUNT(*) AS n, SUM(p.amount) AS paid FROM pays p JOIN orders o ON o.id = p.order_id JOIN custs c ON c.id = o.customer_id JOIN regs r ON r.id = c.reg_id GROUP BY r.name /*c_work*/
-- = Grouped build=c6513324ecdb086c refresh=3e4c32d2f7de0770 chunk-units=fa4a1475c06fee7f units=eb9c9a197d1b2cca lookup=030e2dcf2ad91f67 combination=b07ec01b20b8f3ce hop=22b3582dc648c3ee
CREATE TABLE custs2 (id INT PRIMARY KEY, reg_id INT NULL, name VARCHAR(20) NOT NULL)
CREATE TABLE orders2 (id INT PRIMARY KEY, customer_id INT NULL, status VARCHAR(10) NOT NULL)
CREATE TABLE pays2 (id INT PRIMARY KEY, order_id INT NULL, amount DECIMAL(10,2) NOT NULL)
CREATE TABLE regs2 (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL)
CREATE VIEW v AS SELECT r.name, COUNT(*) AS n, SUM(p.amount) AS paid FROM pays2 p JOIN orders2 o ON o.id = p.order_id JOIN custs2 c ON c.id = o.customer_id JOIN regs2 r ON r.id = c.reg_id GROUP BY r.name
-- = Grouped build=efbda29bf3a53c23 refresh=b99fee4e8c776337 chunk-units=823b7fafdf983836 units=4d9e1716dffd169a lookup=c091f68271f09b70 combination=a01c38285048c0b8 hop=c090f0ad750bee6d
CREATE TABLE floor_witness (id INT PRIMARY KEY, v INT NOT NULL)
CREATE VIEW v AS SELECT id, v FROM floor_witness
-- = Spj build=cce5c4e20874eb3d refresh=4e06a5420e3bcecc chunk-units=5536d374cc375c99 units=1d39e788512e6895
CREATE VIEW v AS SELECT id, customer_id, status FROM orders
-- = Spj build=3516278350f0f399 refresh=18d0a1e65dcdce09 chunk-units=903bb4fe2aa98ddc units=7ad9676d729b58a0
-- tests/regressions/full_mode.rs
CREATE TABLE pay (id INT PRIMARY KEY, method VARCHAR(10) NOT NULL, status VARCHAR(10) NOT NULL)
CREATE VIEW v AS SELECT DISTINCT method, status FROM pay
-- = Grouped build=f5e59d79db4b1e59 refresh=7a561a2c5a5e4e2c chunk-units=5eac9e680c9ed1ce units=ff0adbb00cddeca9
CREATE VIEW v AS SELECT id, method, status FROM pay
-- = Spj build=362c1a93cb2cbfd7 refresh=d71a8287487e473f chunk-units=0dde1be50c63720b units=c553689f8e1de4bc
CREATE VIEW v AS SELECT customer_id, COUNT(*) AS n FROM orders GROUP BY customer_id
-- = Grouped build=af97284abf148bdc refresh=c42daa9f86282d42 chunk-units=9c1f9b578a84d987 units=246bab1c71b47a21
CREATE VIEW v AS SELECT DISTINCT sku FROM products WHERE active = 1 AND NOW() > '2000-01-01'
-- = Full("non-deterministic function NOW") full=8b0c78541f873cbf
CREATE VIEW v AS SELECT p.id, COUNT(*) AS n FROM orders o LEFT JOIN products p ON p.id = o.customer_id GROUP BY p.id
-- = Full("group key on the NULL side of a LEFT JOIN") full=e8e884710186fa52
-- tests/regressions/joins.rs
CREATE TABLE docs (id INT PRIMARY KEY, doc JSON NOT NULL)
CREATE TABLE items (id INT PRIMARY KEY, doc_id INT NOT NULL)
CREATE VIEW v AS SELECT i.id, d.doc, COUNT(*) n FROM items i JOIN docs d ON d.id IN (i.doc_id) GROUP BY i.id, d.doc
-- = Grouped build=686f432b9a7f60d8 refresh=191e3611591a0a68 chunk-units=161733852265c550 units=57fc277e103dd162 lookup=8fd2c7932fba8e44 hop=e63792cb84ca8b3e
CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, doc JSON NOT NULL)
CREATE TABLE grp (gid INT PRIMARY KEY, name VARCHAR(20))
CREATE VIEW v AS SELECT id, grp, SUM(grp) OVER (PARTITION BY id, doc) AS s FROM entities
-- = Grouped build=ff683cf4a7dfc737 refresh=41522a8b7ae07142 chunk-units=07528d72f64d87dd units=11559974cc118781
CREATE TABLE items (order_id INT NOT NULL, line_no INT NOT NULL, qty INT NOT NULL, PRIMARY KEY (order_id, line_no))
CREATE VIEW v AS SELECT i.order_id, i.line_no, i.qty, c.name FROM items i JOIN orders o ON o.id = i.order_id JOIN customers c ON c.id = o.customer_id
-- = Spj build=2faebf5d48dff524 refresh=18d1701dd90b3e25 chunk-units=a6514df537ccb21f units=810e94c0782bcff2 keys=c0496dded78050db hop=20cbb584aff5848c
CREATE VIEW v AS SELECT id, sku, price FROM products WHERE active = 1 ORDER BY price DESC, id LIMIT 3
-- = Global build=e12ba23ceddff23e
CREATE VIEW v AS SELECT id, sku, price FROM products
-- = Spj build=fb24159eddc6413e refresh=ac623a0c371450c7 chunk-units=04a5a55f99faa9e9 units=6e4eb3e03b8fb87f
CREATE VIEW v AS SELECT id, sku FROM products WHERE active = 1
-- = Spj build=def2f7af2b129b71 refresh=cd98fd41c4122077 chunk-units=bd8119191ff03ea2 units=247e8983a8b0332f
CREATE TABLE bits (id BIGINT UNSIGNED PRIMARY KEY, m MEDIUMINT NULL, blb BLOB NULL, txt TEXT NULL, b BIT(8) NULL, b2 BIT(1) NULL)
CREATE VIEW v AS SELECT id, b, b2 FROM bits
-- = Spj build=116257823100be68 refresh=7635f9124352bdc0 chunk-units=a1b7b0853b9ae974 units=898143b77a38eac4
CREATE VIEW v AS SELECT id, m, blb, txt, b FROM bits
-- = Spj build=e90797116cda3b13 refresh=92894d8e0fccd065 chunk-units=a1b7b0853b9ae974 units=898143b77a38eac4
CREATE TABLE rk (id INT PRIMARY KEY, k VARCHAR(10) COLLATE utf8mb4_unicode_ci NULL)
CREATE TABLE tk (id INT PRIMARY KEY, k VARCHAR(10) COLLATE utf8mb4_unicode_ci NULL)
CREATE VIEW v AS SELECT t.id, t.k, r.id AS rid, r.k AS rk FROM tk t JOIN rk r ON r.k = t.k
-- = Spj build=d497bf66cfef5822 refresh=63f976edb6ea9081 chunk-units=9adb1d1f4b3a9748 units=185dd8d8cdea158b keys=4ba1b0bf53b0fbc7 hop=07fb92658bee0677
CREATE TABLE addresses (customer_id INT NOT NULL, seq INT NOT NULL, city VARCHAR(10) NOT NULL, PRIMARY KEY (customer_id, seq), FOREIGN KEY (customer_id) REFERENCES customers (id) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE VIEW v AS SELECT customer_id, seq, city FROM addresses
-- = Spj build=b19124a69ae0a1cb refresh=c437e92332486e4a chunk-units=345c8dde95e9f52c units=2cc29ee83914c6e3 seed=d19c008fc0c28acb
CREATE VIEW v AS SELECT city, COUNT(*) AS n FROM addresses GROUP BY city
-- = Grouped build=cce8534d57fcbf76 refresh=ed261ed07a65337f chunk-units=98d729ac09b20805 units=f24b4a3ec114e2d5 seed=b0cc592bb00c9a79
-- tests/regressions/json.rs
CREATE TABLE jt (id INT PRIMARY KEY, g INT NULL, doc JSON NULL)
CREATE VIEW v AS SELECT doc, COUNT(*) AS n FROM jt GROUP BY doc
-- = Grouped build=76f06045c11f3f49 refresh=3d53e9d1f363472a chunk-units=eab4818d669b589d units=01e53067092c5f5f lookup=21cbab1ffcc60593
CREATE VIEW v AS SELECT g, doc, COUNT(*) AS n FROM jt GROUP BY g, doc
-- = Full("JSON value `doc` in a composite group key: MySQL compares JSON by representation in multi-row IN lists") full=6eac3660b17a5069
CREATE TABLE jdocs (id INT PRIMARY KEY, doc JSON NULL)
CREATE VIEW v AS SELECT doc, COUNT(*) AS n FROM jdocs GROUP BY doc
-- = Grouped build=4c00ec7ee9f07609 refresh=09d2a0bd10fc0ff7 chunk-units=e52b5f9af818e25e units=e61fbffb2143e692 lookup=4915d928f12007d6
CREATE TABLE jt (id INT PRIMARY KEY, doc JSON NULL, ts TIMESTAMP(6) NULL)
CREATE VIEW v AS SELECT doc, MAX(ts) AS mx, COUNT(*) AS n FROM jt GROUP BY doc
-- = Grouped build=33358fb03b4933b4 refresh=5038804fbcfc8ce2 chunk-units=1ff1463707ac5535 units=b5c2e8812eae23c0 lookup=21cbab1ffcc60593
-- tests/regressions/lifecycle.rs
CREATE TABLE entities (id BIGINT NOT NULL PRIMARY KEY, label VARCHAR(32) NOT NULL)
CREATE TABLE links (id BIGINT NOT NULL PRIMARY KEY, entity_id BIGINT NOT NULL)
CREATE VIEW links_by_entity AS SELECT l.id, l.entity_id FROM links l JOIN entities e ON e.id = l.entity_id
-- = Spj build=68d3dac26bf5c0d2 refresh=4c73190da9c65c7a chunk-units=eedac553c891be28 units=33ac8905e18eff34 keys=068455bba48995a3 hop=0e6f9f792dd69bb6
CREATE VIEW v AS SELECT id, customer_id FROM orders WHERE status = 'paid'
-- = Spj build=951f01ab98a52a38 refresh=a73e52044c2eff35 chunk-units=f0dd6ebb89418887 units=070fde1e850f95eb
CREATE VIEW v AS SELECT o.id, o.status, c.name FROM orders o LEFT JOIN customers c ON c.id = o.customer_id
-- = Spj build=bf3c691d45969800 refresh=e5658833ae77648f chunk-units=99edd6f53a120c7b units=d45c3b94dfbc0446 keys=6b9d18d2a050d849 hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT o.id, o.status, p.id AS pay_id, p.amount, c.name FROM orders o LEFT JOIN payments p ON p.order_id = o.id LEFT JOIN customers c ON c.id = o.customer_id
-- = Spj build=e8e54affd8f7a60e refresh=7d8656f222df3122 chunk-units=18527daf3ca4b3f9 units=34f2f4f6ce26a6a3 keys=8ef350e16668badf hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT o.id, o.status, c.name FROM orders o, customers c WHERE c.id = o.customer_id
-- = Spj build=3fecfce933ab721d refresh=5df05fbd7f68f00f chunk-units=5feec7fa5a085262 units=7cad1424d5178d7a keys=ce1a3d14a0ab577b hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT o.id AS k, o.status, c.name FROM orders o LEFT JOIN customers c ON o.customer_id IN (c.id)
-- = Spj build=ae27a11e2d3626fc refresh=c045775b229272f3 chunk-units=79bf40a6e9e47e5c units=031c3cf159ad2a47 keys=607c5b9641902443 hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT o.status, c.name FROM orders o LEFT JOIN customers c ON c.id = o.customer_id
-- = Spj build=2ef397d7b843c150 refresh=b26ae4ca82caa7be chunk-units=99edd6f53a120c7b units=d45c3b94dfbc0446 keys=6b9d18d2a050d849 hop=50b16e32ae35cfbb
CREATE TABLE regions (id INT PRIMARY KEY, name VARCHAR(30) NOT NULL, parent_id INT NULL)
CREATE VIEW v AS SELECT o.id, c.name AS cname, r.name AS rname, p.name AS pname FROM orders o LEFT JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id LEFT JOIN regions p ON p.id = r.parent_id
-- = Spj build=5e31a55edaafb8e6 refresh=8d8e7cf0bbd2ad35 chunk-units=8e52c4d0237b69ae units=74021f36c9e990e5 keys=b1394131a00b3831 hop=50b16e32ae35cfbb
CREATE TABLE marks (id BIGINT PRIMARY KEY, order_id BIGINT NOT NULL, label VARCHAR(20), KEY (order_id))
CREATE VIEW v AS SELECT o.id, o.status, m.label FROM orders o LEFT JOIN marks m ON m.id = o.id
-- = Spj build=acb2a0a01b990a82 refresh=f8c32045b733231e chunk-units=7594fdb9df4db76d units=7d245d3dae7d806c
CREATE TABLE tags (id INT UNSIGNED PRIMARY KEY, order_id BIGINT NOT NULL, label VARCHAR(20), KEY (order_id))
CREATE VIEW v AS SELECT t.id, t.label, o.status FROM tags t JOIN orders o ON o.id = t.order_id
-- = Spj build=9a0a5e6fe76ef6bd refresh=ddc228969857bfd4 chunk-units=db0ea6d4919676c6 units=fde3ac0dcf6a57e7 keys=6b826db986a6ffe3 hop=91da9e88a63c29da
CREATE TABLE parts (order_id BIGINT NOT NULL, seq INT NOT NULL, v INT NOT NULL, PRIMARY KEY (order_id, seq))
CREATE VIEW v AS SELECT pt.order_id, pt.seq, pt.v, o.status FROM parts pt JOIN orders o ON o.id = pt.order_id
-- = Spj build=364f4c7bd41562fb refresh=4a9a22982411d0ed chunk-units=09bdb6e0934f2d67 units=da729e140129a109 keys=b8a52b00a48e37f5 hop=20a1789e037882a0
CREATE VIEW v AS SELECT o.id, o.status, t.label FROM orders o LEFT JOIN tags t ON t.order_id = o.id
-- = Spj build=c389b88f41f3a283 refresh=9df9e38e945f8e9a chunk-units=79aa4b78ca2b1888 units=30b3b7e65a84e457
CREATE VIEW v AS SELECT o.id, o.status, pt.v FROM orders o LEFT JOIN parts pt ON pt.order_id = o.id
-- = Spj build=159564719f4d2445 refresh=2d20890e4222a800 chunk-units=31c7530e3988aafb units=011317957d48495f
CREATE TABLE notes (order_id BIGINT NOT NULL, body VARCHAR(20))
CREATE VIEW v AS SELECT o.id, o.status, n.body FROM orders o LEFT JOIN notes n ON n.order_id = o.id
-- = Spj build=0cf7c9cf18410533 refresh=10081e1a6351c6bf chunk-units=4d6ec4aa80914ce6 units=69e66e134bb22e01
-- tests/regressions/pinned.rs
CREATE TABLE ks (id INT PRIMARY KEY)
CREATE TABLE kv (id INT PRIMARY KEY, ts TINYINT NULL, tu TINYINT UNSIGNED NULL, ms MEDIUMINT NULL, mu MEDIUMINT UNSIGNED NULL, bs BIGINT NULL, bu BIGINT UNSIGNED NULL, g INT AS (ts + 1) STORED, v INT NOT NULL)
CREATE VIEW v AS SELECT k.id, a.v AS a, b.v AS b, c.v AS c, d.v AS d, f.v AS f, h.v AS h, j.v AS j FROM ks k LEFT JOIN kv a ON a.id = k.id AND a.ts = -128 LEFT JOIN kv b ON b.id = k.id AND b.tu = 255 LEFT JOIN kv c ON c.id = k.id AND c.ms IN (-8388608, 8388607) LEFT JOIN kv d ON d.id = k.id AND d.mu = 16777215 LEFT JOIN kv f ON f.id = k.id AND f.bs <=> -9223372036854775808 LEFT JOIN kv h ON h.id = k.id AND h.bu = 18446744073709551615 LEFT JOIN kv j ON j.id = k.id AND j.g = -127
-- = Spj build=1988eed9deed1c45 refresh=d17056e49de1308d chunk-units=e82603896ebaeb10 units=1897e3c6312dfdc9
CREATE TABLE grp (gid SMALLINT UNSIGNED PRIMARY KEY, name VARCHAR(20) NOT NULL)
CREATE TABLE grp_attr (vid INT AUTO_INCREMENT PRIMARY KEY, gid BIGINT NOT NULL, aid TINYINT UNSIGNED NOT NULL, scope SMALLINT NOT NULL, val INT NULL, UNIQUE KEY grp_aid_scope (gid, aid, scope))
CREATE TABLE obj (oid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)
CREATE TABLE obj_attr (vid BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, oid INT UNSIGNED NOT NULL, aid MEDIUMINT UNSIGNED NOT NULL, scope TINYINT NOT NULL, val INT NULL, UNIQUE KEY obj_aid_scope (oid, aid, scope))
CREATE TABLE obj_link (gid MEDIUMINT UNSIGNED NOT NULL, oid INT UNSIGNED NOT NULL, pos INT NOT NULL, PRIMARY KEY (gid, oid))
CREATE VIEW v AS SELECT c.gid AS grp_key, o.oid AS obj_key, MAX(c.pos) AS pos, COUNT(*) AS n, COALESCE(MAX(s1.val), MAX(s0.val)) AS a1, MAX(v0.val) AS a2, MAX(w0.val) AS a4, COALESCE(MAX(ka1.val), MAX(ka0.val)) AS g1, MAX(kn0.val) AS g2, MAX(k.name) AS gname FROM obj_attr v0, grp_attr ka0 JOIN grp k ON k.gid = ka0.gid JOIN obj_link c ON c.gid = k.gid JOIN obj o ON o.oid = c.oid JOIN obj_attr s0 ON s0.oid = o.oid LEFT JOIN grp_attr kn0 ON kn0.gid = c.gid AND kn0.aid = 22 AND kn0.scope = 3 LEFT JOIN obj_attr w0 ON w0.oid = o.oid AND 15 = w0.aid AND w0.scope = 3 LEFT JOIN grp_attr ka1 ON ka1.gid = k.gid AND ka1.scope = 5 AND ka1.aid = 21 LEFT JOIN obj_attr s1 ON s1.oid = o.oid AND s1.aid IN (11) AND s1.scope = 5 WHERE v0.oid = c.oid AND ka0.aid = 21 AND ka0.scope = 3 AND s0.aid = 11 AND s0.scope = 3 AND v0.aid = 12 AND v0.scope = 3 GROUP BY c.gid, o.oid
-- = Grouped build=79faaa9fd8e68698 refresh=54bdede6625d307f chunk-units=8aad1ab4939f59a7 partial=619c487e58b94172 units=de43b805aac7e1eb
CREATE TABLE kind (kid SMALLINT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)
CREATE TABLE obj_attr (vid BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, oid INT UNSIGNED NOT NULL, aid SMALLINT UNSIGNED NOT NULL, scope TINYINT NOT NULL, val INT NULL, UNIQUE KEY obj_aid_scope (oid, aid, scope), FOREIGN KEY (oid) REFERENCES obj (oid) ON DELETE CASCADE ON UPDATE CASCADE, FOREIGN KEY (aid) REFERENCES kind (kid) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE VIEW v AS SELECT c.gid, o.oid, MAX(c.pos) AS pos, MAX(s.val) AS a1, MAX(t.val) AS a2 FROM obj_link c JOIN obj o ON o.oid = c.oid JOIN obj_attr s ON s.oid = o.oid AND s.aid = 11 AND s.scope = 3 LEFT JOIN obj_attr t ON t.oid = o.oid AND t.aid = 12 AND t.scope = 3 GROUP BY c.gid, o.oid
-- = Grouped build=5174a68cbbe06292 refresh=dd4deb26f90bd961 chunk-units=bb4569895894f074 partial=29e0ed00a8969bf1 units=20010b200e5d88af presence=c1d3a7687ef1f6bb
CREATE VIEW v AS SELECT c.gid, c.oid, MAX(c.pos) AS pos, MAX(s.val) AS a1 FROM obj_link c LEFT JOIN obj_attr s ON s.oid = c.oid AND s.aid = 11 GROUP BY c.gid, c.oid
-- = Grouped build=cd8681b3171e236f refresh=0fc36d88ded4ed11 chunk-units=bc0643252e453b79 partial=fa4fb440245f95c5 units=b65eaf1245ff694e presence=60f003fa5b0279f8
CREATE TABLE obj_tag (tid INT PRIMARY KEY, oid INT UNSIGNED NULL, tag VARCHAR(10) NOT NULL, FOREIGN KEY (oid) REFERENCES obj (oid) ON DELETE SET NULL ON UPDATE CASCADE)
CREATE VIEW v AS SELECT c.gid, c.oid, COUNT(g.tid) AS tags FROM obj_link c LEFT JOIN obj_tag g ON g.oid = c.oid GROUP BY c.gid, c.oid
-- = Grouped build=ae8ca301f3fa9e3c refresh=a8cfe73f310eb058 chunk-units=8d600a7107da5dbf partial=672274061c823b27 units=f52785a71728d591
CREATE VIEW v AS SELECT a.vid, a.val, o.label FROM obj_attr a JOIN obj o ON o.oid = a.oid WHERE a.aid IN (11, 12)
-- = Spj build=c2fa42f0c7a8dda4 refresh=2518791fe7aa130e chunk-units=4a686045622d81b7 units=9b8ef6d7d8ed0a8e keys=5be6b3a29cfbe9c3 presence=4b6dc16b8bceef14 hop=242c6c07b7831e33
CREATE VIEW v AS SELECT c.gid, c.oid, MAX(t.val) AS a3 FROM obj_link c LEFT JOIN obj_attr t ON t.oid = c.oid AND t.aid = 50 AND t.scope = 3 GROUP BY c.gid, c.oid HAVING MAX(t.val) IS NULL OR MAX(t.val) > 55
-- = Grouped build=9c7e0ba43144f00d refresh=0b00e1bdf4331a58 chunk-units=c972ebda76279b9e partial=2a1ec48cad08589d units=cb3e9e5ff014f93e seed=eac3f8b025b46685
CREATE TABLE grp (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)
CREATE TABLE obj_attr (vid BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, oid INT UNSIGNED NOT NULL, aid SMALLINT UNSIGNED NOT NULL, val INT NULL, UNIQUE KEY obj_aid (oid, aid), FOREIGN KEY (oid) REFERENCES obj (oid) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE TABLE obj_link (gid INT UNSIGNED NOT NULL, oid INT UNSIGNED NOT NULL, pos INT NOT NULL, PRIMARY KEY (gid, oid), FOREIGN KEY (oid) REFERENCES obj (oid) ON DELETE CASCADE ON UPDATE CASCADE, FOREIGN KEY (gid) REFERENCES grp (gid) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE VIEW v AS SELECT c.gid, COUNT(*) AS n, SUM(a.val) AS s FROM obj_link c JOIN obj_attr a ON a.oid = c.oid AND a.aid = 11 GROUP BY c.gid
-- = Grouped build=a9f199394f4f4ef8 refresh=3baa6a87ceb6f322 chunk-units=75e1b8d08cd21715 units=6e4b22a4131dffd5 lookup=a2801b3d91bcd6cc hop=6924fe15c9a77845 seed=29c99e3db292a819
CREATE VIEW v AS SELECT c.gid AS grp_id, SUM(a.val) AS total, COUNT(*) AS cnt FROM obj_attr a JOIN obj_link c ON c.oid = a.oid WHERE a.aid IN (11) GROUP BY c.gid
-- = Grouped build=fef7e49bd7d3c9b1 refresh=fa6990aada8e0aaf chunk-units=6298afdf9dac522a units=0456c89ff7fc4e5c lookup=cbcc13b2142bc09a hop=6924fe15c9a77845 seed=dde09d58521a7cfe
CREATE VIEW v AS SELECT c.gid, COUNT(*) AS n, SUM(a.val) AS s FROM obj_link c, obj_attr a WHERE c.oid = a.oid AND 11 = a.aid GROUP BY c.gid
-- = Grouped build=ff662a19f17a7911 refresh=5a0921cc37ee5d9d chunk-units=bfcd8b44aa55a063 units=b1332c955770f4fa lookup=75d1c53b3fc16bca hop=6924fe15c9a77845 seed=29c99e3db292a819
CREATE VIEW v AS WITH w AS (SELECT c.gid AS g, a.val AS v FROM obj_link c JOIN obj_attr a ON a.oid = c.oid AND a.aid = 11) SELECT g AS group_key, COUNT(*) AS n, SUM(v) AS s FROM w GROUP BY g
-- = Grouped build=6dcf8e4a17d7d13f refresh=63103ed1e9b83ab7 chunk-units=abe307e9a64bdb6c units=fd28b3915a9fd250 lookup=167be851a10534d5 hop=af230aedd1b909b4 seed=29c99e3db292a819
CREATE TABLE obj_box (bid INT PRIMARY KEY, oid INT UNSIGNED NOT NULL, FOREIGN KEY (oid) REFERENCES obj (oid) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE VIEW v AS SELECT c.gid, COUNT(*) AS n, SUM(b.bid) AS sb FROM obj_link c JOIN obj_box b ON b.oid = c.oid GROUP BY c.gid
-- = Grouped build=97bd3af115efb54b refresh=7c817278f2ecb659 chunk-units=fec0b835ee2dcda9 units=3793cd360bf18691 lookup=fdc173fb8d9d766a hop=6924fe15c9a77845 seed=437b63787e40010e
CREATE TABLE box_item (iid INT PRIMARY KEY, bid INT NOT NULL, w INT NOT NULL, FOREIGN KEY (bid) REFERENCES obj_box (bid) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE VIEW v AS SELECT c.gid, COUNT(*) AS n, SUM(i.w) AS w FROM obj_link c JOIN obj_box b ON b.oid = c.oid JOIN box_item i ON i.bid = b.bid GROUP BY c.gid
-- = Grouped build=256f301cb9e8d697 refresh=9ff897841305253c chunk-units=38a60f014cb9ab15 units=c00c777afeef1b86 lookup=631cd1833ea46ac9 combination=b30956006f264ca9 hop=5c8e98148666f806 seed=ce4a2258d4fc9c49
CREATE TABLE obj_part (pid INT PRIMARY KEY, oid INT UNSIGNED NULL, qty INT NOT NULL, FOREIGN KEY (oid) REFERENCES obj (oid) ON DELETE SET NULL ON UPDATE CASCADE)
CREATE VIEW v AS SELECT c.gid, COUNT(p.pid) AS np, SUM(p.qty) AS q FROM obj_link c LEFT JOIN obj_part p ON p.oid = c.oid GROUP BY c.gid
-- = Grouped build=8811898c2c9d7661 refresh=89304475d48fee49 chunk-units=34e97d59dcf5c9da units=3c51e2c4b3434d47 lookup=7ef22df4bc3a1842 hop=6924fe15c9a77845 seed=135f87c3a7e8b7e0
CREATE VIEW v AS SELECT a.vid, a.val, c.gid, c.pos FROM obj_attr a JOIN obj_link c ON c.oid = a.oid WHERE a.aid IN (11, 12)
-- = Spj build=36e87af3480ad43c refresh=63fc6a3427bf3d16 chunk-units=fb07184c2546daa7 units=2fe2eb0e28fc7662 keys=72a45f8fe3456e4c hop=242c6c07b7831e33 seed=539e0047de51522c
CREATE TABLE entities (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)
CREATE TABLE items (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)
CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, pos INT NOT NULL, PRIMARY KEY (gid, eid), FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, FOREIGN KEY (gid) REFERENCES items (gid))
CREATE VIEW v AS SELECT l.gid, COUNT(*) AS n, SUM(l.pos) AS s, MAX(l.eid) AS k FROM links l GROUP BY l.gid
-- = Grouped build=fa49c1fb83c8aa11 refresh=71d502bd1c4e41af chunk-units=f8f91d7d69e1f4a3 units=bbb3d07e3aee6c43 seed=faec50cf5f75ed9a
CREATE VIEW v AS SELECT l.gid, COUNT(*) AS n, SUM(l.pos) AS s FROM links l GROUP BY l.gid
-- = Grouped build=62d48979e9f7de5d refresh=5a6dd50ba78ca23f chunk-units=0c3ee4e400331ac7 units=53348e01d711d2ea seed=faec50cf5f75ed9a
CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, pos INT NOT NULL, PRIMARY KEY (eid, gid), FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, FOREIGN KEY (gid) REFERENCES items (gid))
CREATE VIEW v AS SELECT l.gid, l.eid, l.pos FROM links l
-- = Spj build=e7ee85e54bb0e87c refresh=f8d30d5d7fc6c3b8 chunk-units=01c239d39210bfd9 units=af89999da5bbf7c5 seed=f46b97b3f76197d7
CREATE VIEW v AS SELECT l.gid, l.pos FROM links l
-- = Spj build=111885b0f5a74b66 refresh=abc49d04339c5e86 chunk-units=b44441521c8eb675 units=a84a144c576ef8a7 seed=f46b97b3f76197d7
CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, pos INT NOT NULL, PRIMARY KEY (gid, eid), FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, FOREIGN KEY (gid) REFERENCES items (gid))
CREATE VIEW v AS SELECT l.gid, l.eid, l.pos FROM links l
-- = Spj build=e7ee85e54bb0e87c refresh=3b6d989bf9eb7ba1 chunk-units=6adb73bda9d1f176 units=9f7aea3c667e9d5e seed=faec50cf5f75ed9a
CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, pos INT NOT NULL, PRIMARY KEY (eid, gid), FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, FOREIGN KEY (gid) REFERENCES items (gid))
CREATE VIEW v AS SELECT l.gid, l.eid AS fk, l.pos FROM links l
-- = Spj build=a0da349b59f6dd9d refresh=8f1c98fef27db0ec chunk-units=01c239d39210bfd9 units=af89999da5bbf7c5 seed=f46b97b3f76197d7
CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, pos INT NOT NULL, tag VARCHAR(120) NOT NULL DEFAULT '', PRIMARY KEY (gid, eid), FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, FOREIGN KEY (gid) REFERENCES items (gid))
CREATE VIEW v AS SELECT l.gid, l.tag, COUNT(*) AS n, SUM(l.pos) AS s, MAX(l.eid) AS k FROM links l GROUP BY l.gid, l.tag
-- = Grouped build=6a05ef1ab81bd0e0 refresh=de9efaf98262d133 chunk-units=4b3bfd9f47201b7a units=5b55bd5299c44bd7 seed=640fe940b5f09b43
CREATE TABLE item (iid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)
CREATE TABLE item_link (child_id INT UNSIGNED NOT NULL, parent_id INT UNSIGNED NOT NULL, PRIMARY KEY (parent_id, child_id), FOREIGN KEY (parent_id) REFERENCES item (iid) ON DELETE CASCADE ON UPDATE CASCADE, FOREIGN KEY (child_id) REFERENCES item (iid) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE TABLE item_value (vid BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, item_id INT UNSIGNED NOT NULL, key_id SMALLINT UNSIGNED NOT NULL, scope_id TINYINT NOT NULL, val INT NULL, UNIQUE KEY item_key_scope (item_id, key_id, scope_id), FOREIGN KEY (item_id) REFERENCES item (iid) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE VIEW v AS SELECT l.parent_id AS g, COUNT(*) AS n, SUM(v.val) AS s FROM item_link l JOIN item_value v ON v.item_id = l.child_id AND v.key_id = 99 AND v.scope_id = 3 GROUP BY l.parent_id
-- = Grouped build=c6c31c9480be7a0a refresh=b610a91a1ab8f75c chunk-units=cffea30576640562 units=094899c6adb6afb1 lookup=d575555b4d0994c1 hop=b5203263c0912b46 seed=70c1fadd12bf68fd
CREATE TABLE item_child (mid INT PRIMARY KEY, item_id INT UNSIGNED NOT NULL, FOREIGN KEY (item_id) REFERENCES item (iid) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE VIEW v AS SELECT l.parent_id AS g, COUNT(*) AS n FROM item_link l JOIN item_child c ON c.item_id = l.child_id GROUP BY l.parent_id
-- = Grouped build=ef51d444daa4e218 refresh=909e550a4e7d3022 chunk-units=852800cd22173b0e units=54ef942088f5d6c2 lookup=30709e38c240c248 hop=b5203263c0912b46 seed=526b1a64131a064b
CREATE TABLE child_item (cid INT PRIMARY KEY, mid INT NOT NULL, w INT NOT NULL, FOREIGN KEY (mid) REFERENCES item_child (mid) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE VIEW v AS SELECT l.parent_id AS g, COUNT(*) AS n, SUM(ci.w) AS sw FROM item_link l JOIN item_child c ON c.item_id = l.child_id JOIN child_item ci ON ci.mid = c.mid GROUP BY l.parent_id
-- = Grouped build=d558fe9209a8adc0 refresh=663dfec1644b5af3 chunk-units=c07ffa819c59cd4c units=e2e5461dd6be8dd0 lookup=1cda06e2860ed36c combination=00bc42d3d84c4615 hop=5fea27671657e006 seed=acf97010871eab58
CREATE TABLE item_soft (sid INT PRIMARY KEY, item_id INT UNSIGNED NULL, qty INT NOT NULL, FOREIGN KEY (item_id) REFERENCES item (iid) ON DELETE SET NULL ON UPDATE CASCADE)
CREATE VIEW v AS SELECT l.parent_id AS g, COUNT(s.sid) AS ns, SUM(s.qty) AS q FROM item_link l LEFT JOIN item_soft s ON s.item_id = l.child_id GROUP BY l.parent_id
-- = Grouped build=2933ee781f5a0161 refresh=7550d4a572becd38 chunk-units=05a4da63c5c3df24 units=c9ffb6bd12d4684f lookup=ea592665a41c7b47 hop=b5203263c0912b46 seed=82a78f78d8b726e7
CREATE TABLE entities (id INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)
CREATE TABLE items (id INT UNSIGNED PRIMARY KEY, entity_id INT UNSIGNED NOT NULL, qty INT NOT NULL, FOREIGN KEY (entity_id) REFERENCES entities (id) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE VIEW v AS SELECT id, entity_id, qty FROM items WHERE qty >= 0
-- = Spj build=fe3cbebbfd28efad refresh=d51eb8afb9af4a41 chunk-units=6d52885719694798 units=e978b79f35245765 seed=b6e9a866e5c0be22
-- tests/regressions/short_image.rs
CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, name VARCHAR(20) NOT NULL, note TEXT NULL)
CREATE TABLE items (id INT PRIMARY KEY, entity_id INT NOT NULL, price DECIMAL(10,2) NOT NULL)
CREATE VIEW v AS SELECT i.id, i.price, e.name FROM items i JOIN entities e ON e.id = i.entity_id
-- = Spj build=30558d0c6a76cb55 refresh=6d65184953d67527 chunk-units=fe0c8cf78a846409 units=34301d365242e1f3 keys=8221fcff21e7bba0 hop=234de209f875e827
CREATE VIEW v AS SELECT e.grp, COUNT(*) AS n FROM items i JOIN entities e ON e.id = i.entity_id GROUP BY e.grp
-- = Grouped build=cd32bdb48a341366 refresh=3c186e11f0397a30 chunk-units=98d165ff19bc867e units=070298876b240176 lookup=9d01dfc1b0220251 hop=8e1c5c8f17588e26
CREATE VIEW v AS SELECT id, note FROM entities WHERE note IS NOT NULL
-- = Spj build=f32be9f8dbc20135 refresh=a470fb5065b0a862 chunk-units=9eee6f36de1a9802 units=e10f80d74211b631
CREATE TABLE links (id INT PRIMARY KEY, a INT NOT NULL, b INT NOT NULL, v INT AS (a * 2) VIRTUAL)
CREATE VIEW v AS SELECT id, a, b FROM links WHERE b > 0
-- = Spj build=4c72430e3447b94c refresh=70f35339215e31d6 chunk-units=414b4f9b3926739e units=1ad5331752721946
-- tests/rename_invariance.rs
CREATE TABLE entity ( id INT NOT NULL PRIMARY KEY, grp_id INT NULL, label VARCHAR(32) NULL, score INT NOT NULL DEFAULT 0, KEY k_entity_grp (grp_id) )
CREATE TABLE grp ( id INT NOT NULL PRIMARY KEY, label VARCHAR(32) NOT NULL, weight INT NOT NULL DEFAULT 0 )
CREATE VIEW v AS SELECT e.id, e.label, g.label AS grp_label, e.score FROM entity e␊             JOIN grp g ON g.id = e.grp_id WHERE e.score > 10
-- = Spj build=361af2a4b3a6f369 refresh=20ac293e7c8dbf33 chunk-units=8931b135ff2d8c4a units=b7af77283f8c3cc4 keys=6694b9d0c14fb7ec hop=168754c2f3386e97
CREATE VIEW v AS SELECT e.id, e.score, g.label AS grp_label, g.weight FROM entity e␊             LEFT JOIN grp g ON g.id = e.grp_id
-- = Spj build=4e86e95de474363f refresh=59df172fad77bcd5 chunk-units=8188aad5fe281c3f units=0a55cbdccf3780f0 keys=a78c0d5857619363 hop=168754c2f3386e97
CREATE VIEW v AS SELECT e.grp_id, COUNT(*) AS n, SUM(e.score) AS total, MAX(e.label) AS top␊             FROM entity e GROUP BY e.grp_id
-- = Grouped build=0e2901571825b79d refresh=f581cf7c0404b8dd chunk-units=8bac027122edc73f units=74d81507dcabf08d
CREATE TABLE attr_value ( owner_id INT NOT NULL, slot INT NOT NULL, val VARCHAR(32) NULL, num INT NULL, PRIMARY KEY (owner_id, slot), KEY k_slot (slot), CONSTRAINT fk_attr_owner FOREIGN KEY (owner_id) REFERENCES entity (id) ON DELETE CASCADE ON UPDATE CASCADE )
CREATE VIEW v AS SELECT e.id, e.label, a1.val AS first_val, a2.num AS second_num FROM entity e␊             JOIN attr_value a1 ON a1.owner_id = e.id AND a1.slot = 1␊             LEFT JOIN attr_value a2 ON a2.owner_id = e.id AND a2.slot = 2␊             WHERE e.score >= 0
-- = Spj build=651e794770339750 refresh=466d7d3acf92f864 chunk-units=9eba197c51bff398 units=2fd7c36499e1ee3d
CREATE VIEW v AS SELECT a.slot, COUNT(*) AS n, SUM(a.num) AS total FROM attr_value a␊             JOIN entity e ON e.id = a.owner_id WHERE a.slot IN (1, 2, 3) GROUP BY a.slot
-- = Grouped build=cb76ab319408e85d refresh=91fc7b72dd810821 chunk-units=df638759da831f61 units=65a3b5a350d1f504 lookup=6b2bfc9c37c0d72d hop=6b1079763b80aac1 seed=c0ccdf647784ccd8
CREATE TABLE link ( a_id INT NOT NULL, b_id INT NOT NULL, note VARCHAR(16) NULL, PRIMARY KEY (a_id, b_id), KEY k_link_b (b_id), CONSTRAINT fk_link_a FOREIGN KEY (a_id) REFERENCES entity (id) ON DELETE CASCADE ON UPDATE CASCADE )
CREATE VIEW v AS SELECT l.a_id, l.b_id, l.note, e.label FROM link l JOIN entity e ON e.id = l.b_id
-- = Spj build=b9d6cf34ec326349 refresh=5e7a129c01b7e01e chunk-units=937af65328bb59ae units=60ec72e2a6da9702 keys=2fe2791a84eaf105 hop=910e78c8bd6d1dd9 seed=fd5db9475e9052e3
CREATE VIEW v AS SELECT e.id, e.label FROM entity e␊             WHERE EXISTS (SELECT 1 FROM link l WHERE l.a_id = e.id AND l.note = 'x')
-- = Spj build=45cbf2582b19623e refresh=c3653a3c3d60dfc6 chunk-units=ad77973bfdd0897c units=eef732f4dc46ddac
CREATE VIEW v AS WITH big AS (SELECT id, grp_id FROM entity WHERE score > 50)␊             SELECT g.id, g.label, COUNT(*) AS n FROM grp g JOIN big b ON b.grp_id = g.id␊             GROUP BY g.id, g.label
-- = Grouped build=e92e96976f886189 refresh=8f154ec81e5eef92 chunk-units=e14701fe4ccf2afb units=f95cc80914de2556
CREATE VIEW v AS SELECT id, grp_id, ROW_NUMBER() OVER (PARTITION BY grp_id ORDER BY id) AS rn,␊                    COUNT(*) OVER (PARTITION BY grp_id) AS n FROM entity
-- = Grouped build=39bd60cd44f56528 refresh=d6166ae14b6f6939 chunk-units=70a6a89ecac619c9 units=1e99e28a9b0598cd
CREATE VIEW v AS SELECT DISTINCT grp_id, COUNT(*) AS n FROM entity GROUP BY grp_id
-- = Grouped build=a50a92fdcec19607 refresh=f6ae1a38763d1dfc chunk-units=e0fb55d931575522 units=127ab6e2904fd7f9
CREATE TABLE t (id INT PRIMARY KEY, a INT, e INT, k1 INT, k2 VARCHAR(10), big BIGINT UNSIGNED, amount DECIMAL(12,4), s VARCHAR(20), price DECIMAL(10,2), total INT, note TEXT, customer_id INT, n INT)
CREATE VIEW v AS WITH t AS (SELECT grp_id, COUNT(*) AS n, SUM(score) AS s FROM entity GROUP BY grp_id)␊             SELECT grp_id, s FROM t WHERE grp_id > 2 AND n > 1
-- = Grouped build=bd2b2524d6ac9af4 refresh=7586be4f34564f83 chunk-units=f0c025dd9c468e98 units=b868ecda40bfdd3a
CREATE VIEW v AS WITH t AS (SELECT grp_id, SUM(score) AS s FROM entity GROUP BY grp_id)␊             SELECT g.label, t.s FROM grp g JOIN t ON t.grp_id = g.id
-- = Grouped build=669a84ce85f95fec refresh=18ca505b8f19afb1 chunk-units=4bf5f0bb65180ec7 units=4991fdb84e2b0df2
CREATE VIEW v AS select user, score from entity where score > USER()
-- = Full("non-deterministic function USER") full=349f94876525dc4d
-- tests/soak_widen.rs
CREATE TABLE entities ( id INT NOT NULL PRIMARY KEY, grp INT NOT NULL, kind VARCHAR(16) NULL, amount DECIMAL(10,2) NULL, state VARCHAR(12) NULL, weight DOUBLE NULL, created_at DATETIME(6) NOT NULL, note VARCHAR(255) NULL, meta JSON NULL, spare_at TIMESTAMP(3) NULL DEFAULT NULL, UNIQUE KEY k_id_grp (id, grp), KEY k_grp (grp) )
CREATE TABLE items ( id BIGINT NOT NULL PRIMARY KEY, entity_id INT NULL, grp INT NOT NULL, qty INT NOT NULL, price DECIMAL(10,2) NOT NULL, label VARCHAR(24) NULL, KEY k_entity (entity_id) )
CREATE TABLE kind (kid INT NOT NULL, rid INT NOT NULL, PRIMARY KEY (kid, rid))
CREATE TABLE tags ( item_id INT NOT NULL, tag VARCHAR(24) NOT NULL, n INT NOT NULL, PRIMARY KEY (item_id, tag) )
CREATE VIEW v AS SELECT e.id, e.kind FROM entities e WHERE e.id IN (SELECT i.entity_id FROM items i JOIN tags t ON t.item_id = i.id WHERE i.qty > 3)
-- = Spj build=e82b1210db83a417 refresh=14969ee5400fc8cb chunk-units=e8ebc060204750b1 units=258fb2377785b67e lookup=d23b1b002ffe964f
CREATE TABLE grp (gid INT PRIMARY KEY, name VARCHAR(20))
CREATE VIEW v AS SELECT i.entity_id, e.grp, COUNT(*) AS n, SUM(i.qty * i.price) AS revenue, MIN(g.rate) AS min_rate, MAX(g.rate) AS max_rate, AVG(i.qty) AS avg_qty FROM items i LEFT JOIN entities e ON e.id = i.entity_id LEFT JOIN `groups` g ON g.id = e.grp GROUP BY i.entity_id, e.grp HAVING COUNT(*) > 1
-- = Grouped build=4d63c76c07a49293 refresh=c05b4aac1dcc7dc9 chunk-units=8896a3b6cf16b14c units=2000a544443f11f8 lookup=5f54de39d2219bae
CREATE TABLE upd_refs ( entity_id INT NOT NULL PRIMARY KEY, note VARCHAR(24) NULL, CONSTRAINT fk_upd_refs_entity FOREIGN KEY (entity_id) REFERENCES entities (id) ON UPDATE CASCADE )
CREATE VIEW v AS SELECT entity_id, note FROM upd_refs
-- = Spj build=3c75aa06a502e0ab refresh=5147c3dbd12c120d chunk-units=b7af0a1c9ef1ef1a units=ba3c964a3983f63c
CREATE TABLE rest_children ( id INT NOT NULL PRIMARY KEY, entity_id INT NOT NULL, KEY k_rest_entity (entity_id), CONSTRAINT fk_rest_entity FOREIGN KEY (entity_id) REFERENCES entities (id) ON DELETE RESTRICT ON UPDATE RESTRICT )
CREATE VIEW v AS SELECT entity_id, COUNT(*) AS n FROM rest_children GROUP BY entity_id
-- = Grouped build=b1b5bd532097a132 refresh=01fe48c837cd7d9f chunk-units=e821114a71dc7f06 units=c6f60d554549f008
CREATE TABLE refs_comp ( entity_id INT NOT NULL, grp INT NOT NULL, seq INT NOT NULL, PRIMARY KEY (entity_id, grp, seq), CONSTRAINT fk_refs_comp_entity FOREIGN KEY (entity_id, grp) REFERENCES entities (id, grp) ON DELETE CASCADE )
CREATE VIEW v AS SELECT grp, COUNT(*) AS n FROM refs_comp GROUP BY grp
-- = Grouped build=f7bc81990bb95fb8 refresh=b039640b9f1544a1 chunk-units=ced08640297266d8 units=69fe3c26478b8af8
CREATE TABLE entity_refs ( entity_id INT NOT NULL, seq INT NOT NULL, city VARCHAR(30) NOT NULL, PRIMARY KEY (entity_id, seq), CONSTRAINT fk_entity_refs_entity FOREIGN KEY (entity_id) REFERENCES entities (id) ON DELETE CASCADE )
CREATE VIEW v AS SELECT r.entity_id, c.grp FROM entity_refs r JOIN refs_comp c ON c.entity_id = r.entity_id
-- = Spj build=56d13293b34f0d10 refresh=7f6826b9fd738909 chunk-units=90cd7e5e6627d5f6 units=8714a1f5ae418b4f keys=0c47f7d70249e009 hop=7db2a1aff3c77688 seed=36e196e73f58a7e2
-- tests/source_units.rs
CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL)
CREATE TABLE links (id INT PRIMARY KEY, entity_id INT NOT NULL, v INT NOT NULL, CONSTRAINT fk_links_entity FOREIGN KEY (entity_id) REFERENCES entities(id))
CREATE VIEW v AS SELECT l.id, l.entity_id, e.grp FROM links l JOIN entities e ON e.id = l.entity_id
-- = Spj build=d73547b247833ac1 refresh=55ffc4ae87a73bbd chunk-units=eedac553c891be28 units=33ac8905e18eff34 keys=068455bba48995a3 hop=0e6f9f792dd69bb6
CREATE VIEW v AS SELECT COUNT(*) AS n FROM links
-- = Global build=999e228951d28d3d
-- tests/supervisor.rs
CREATE TABLE ctr (id INT PRIMARY KEY, grp INT NOT NULL, v BIGINT NOT NULL, seq BIGINT NOT NULL, note VARCHAR(60) NULL, KEY (grp))
CREATE VIEW v AS SELECT id, grp, v, seq, note FROM ctr
-- = Spj build=89c240effaf3bbd7 refresh=d075465fa4def69b chunk-units=08b5d85ac11cdd06 units=8d3307e13e149911
CREATE VIEW v AS SELECT grp, COUNT(*) AS n, SUM(v) AS sv, MAX(seq) AS mseq FROM ctr GROUP BY grp
-- = Grouped build=9b55575842b51f78 refresh=e0fb818271783a51 chunk-units=4f5a3b17cfec7663 units=de58a0a575a687d5
CREATE TABLE grps (id INT PRIMARY KEY, name VARCHAR(40) NOT NULL)
CREATE VIEW v AS SELECT c.id, c.seq, c.v, g.name FROM ctr c JOIN grps g ON g.id = c.grp
-- = Spj build=9ca8daa5699fd40e refresh=961df1dfcbe2244e chunk-units=0805000638ffdaa0 units=30928d7f23a71ec4 keys=fadd89c5d9b99fac hop=ebdad698a868eaa3
CREATE VIEW v AS SELECT g.id, g.name, c.id AS cid, c.v, c.seq FROM grps g JOIN ctr c ON c.grp = g.id
-- = Spj build=ce4af7b671bd8ac0 refresh=1f099ddf08abafb6 chunk-units=a9708d7aaf30fe42 units=0609cbc164f3c041
CREATE VIEW v AS SELECT grp, MAX(seq) AS mseq FROM ctr WHERE NOW() > '2000-01-01' GROUP BY grp
-- = Full("non-deterministic function NOW") full=bcf59a0c3b0462c1
CREATE VIEW v AS SELECT c.id, c.seq, g.name FROM ctr c JOIN grps g ON g.id = c.grp
-- = Spj build=88d4a14ff060e059 refresh=b77558285631b06f chunk-units=0805000638ffdaa0 units=30928d7f23a71ec4 keys=fadd89c5d9b99fac hop=ebdad698a868eaa3
CREATE TABLE lk (cid INT NOT NULL, gid INT NOT NULL, KEY (cid), KEY (gid))
CREATE VIEW v AS SELECT c.id, c.seq, g.name FROM ctr c JOIN lk ON lk.cid = c.id JOIN grps g ON g.id = lk.gid
-- = Spj build=06cd9928ef544c87 refresh=c1f4bb3cb287bb9c chunk-units=d764510d7932856e units=432257324b141a7e keys=1b094bf0809deca6 hop=a2c609f05687fc89
CREATE TABLE b (id INT PRIMARY KEY, p INT NOT NULL, v INT NOT NULL)
CREATE TABLE bp (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL)
CREATE VIEW v AS SELECT b.id, b.v, bp.name FROM b JOIN bp ON bp.id = b.p
-- = Spj build=e015af45068b41d2 refresh=816fbd05e8d0ffd6 chunk-units=03fca6f0a17cb8c4 units=66daa28e6e4cb253 keys=718a57f0e6bb340b hop=3a5e1216d8151ed7
CREATE TABLE a (id INT PRIMARY KEY, v INT NOT NULL)
CREATE VIEW v AS SELECT id, v FROM a
-- = Spj build=eb615471dda48514 refresh=016cd5bf869b438d chunk-units=7dd3a082aeb71e3f units=5927dfe2a89a955a
CREATE TABLE entity (id INT PRIMARY KEY, v BIGINT NOT NULL)
CREATE VIEW v AS SELECT id, v FROM entity
-- = Spj build=b9f7323f7da22a11 refresh=691a72c8c50734d0 chunk-units=4994325800c9b6c9 units=1b7312705f2d3675
CREATE TABLE item (id INT PRIMARY KEY, entity_id INT NOT NULL, n INT NOT NULL, KEY (entity_id))
CREATE VIEW v AS SELECT entity_id, COUNT(*) AS n, SUM(n) AS total FROM item GROUP BY entity_id
-- = Grouped build=f34c20bfa55686cb refresh=2497fa0cf2b8201d chunk-units=774cc334297e8a94 units=6a985e6a51a7e0d0
CREATE TABLE entities (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)
CREATE TABLE items (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)
CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, pos INT NOT NULL, PRIMARY KEY (gid, eid), FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, FOREIGN KEY (gid) REFERENCES items (gid))
CREATE VIEW v AS SELECT l.gid, SUM(l.pos) AS s, COUNT(*) AS n FROM links l GROUP BY l.gid
-- = Grouped build=7b5821e612652c33 refresh=2c3d8e4f646dd3d1 chunk-units=9374e4e65d4b11e5 units=89ea01c6359276db seed=faec50cf5f75ed9a
-- tests/target_units.rs
CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL)
CREATE TABLE links (id INT PRIMARY KEY, entity_id INT NOT NULL, v INT NOT NULL, CONSTRAINT fk_links_entity FOREIGN KEY (entity_id) REFERENCES entities(id))
CREATE VIEW v AS SELECT l.entity_id AS unit, COUNT(*) AS n, SUM(l.v) AS total FROM links l JOIN entities e ON e.id = l.entity_id GROUP BY l.entity_id
-- = Grouped build=f3a39a1b170f4752 refresh=508cf001165918d1 chunk-units=a4adc0d5df35b883 units=3aa18ea31750e901
CREATE TABLE entities (id INT PRIMARY KEY, name_ci VARCHAR(32) NOT NULL)
CREATE VIEW v AS SELECT name_ci AS name, COUNT(*) AS n FROM entities GROUP BY name_ci
-- = Grouped build=2969421494466bbf refresh=a5e530fc284045cb chunk-units=3c5b8df644c613d4 units=8153fb194e456e3a
-- tests/targets.rs
CREATE TABLE a (id INT PRIMARY KEY, val VARCHAR(16))
CREATE TABLE b (id INT PRIMARY KEY, val VARCHAR(16))
CREATE VIEW v AS SELECT 'a' AS src, id, val FROM a UNION SELECT 'b', id, val FROM b
-- = Full("set operation (UNION/INTERSECT/EXCEPT)") full=231350a01f6bfc91
CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)
CREATE TABLE items (id INT PRIMARY KEY, entity_id INT NOT NULL, amount DECIMAL(10,2) NOT NULL)
CREATE VIEW v AS SELECT e.id AS id, e.name AS name, i.amount AS amount FROM entities e JOIN items i ON i.entity_id = e.id
-- = Spj build=7dfc8b8ae7a24c86 refresh=1b894bcda3d683cb chunk-units=fed0eaaee6777422 units=12a9a7f99931629f
CREATE VIEW v AS SELECT e.id, e.name, i.amount FROM entities e JOIN items i ON i.entity_id = e.id
-- = Spj build=d32028e0b8e10315 refresh=5e1f6667f4c63b7b chunk-units=fed0eaaee6777422 units=12a9a7f99931629f
CREATE VIEW v AS SELECT i.id AS id, e.name AS name, i.amount AS amount FROM items i JOIN entities e ON e.id = i.entity_id
-- = Spj build=4e00899d3455cca6 refresh=648cea8ba9f1e98f chunk-units=fe0c8cf78a846409 units=34301d365242e1f3 keys=8221fcff21e7bba0 hop=234de209f875e827
CREATE TABLE items (id INT PRIMARY KEY, entity_id INT NOT NULL, amount DECIMAL(10,2) NOT NULL, attr TIME NOT NULL)
CREATE VIEW v AS SELECT COUNT(*) AS n, SUM(i.amount) AS total FROM items i GROUP BY i.attr
-- = Grouped build=ccfe29488c04242f refresh=61c39241c20940e5 chunk-units=93deb19cc1aadd3a units=4cc613fb7aaa0ed4
CREATE TABLE payments ( id BIGINT NOT NULL PRIMARY KEY, order_id BIGINT NULL, method ENUM('card','paypal','wire','cash') NOT NULL, amount DECIMAL(12,2) NOT NULL, status VARCHAR(16) NOT NULL DEFAULT 'ok', paid_at TIMESTAMP(6) NULL DEFAULT NULL, KEY k_order (order_id) )
CREATE VIEW v AS SELECT COUNT(*) AS n, SUM(p.amount) AS total FROM payments p
-- = Global build=b8f257b448127c2e
CREATE TABLE items (id INT PRIMARY KEY, entity_id INT NOT NULL, amount DECIMAL(10,2) NOT NULL)
CREATE VIEW v AS SELECT i.id AS id, e.name AS name, i.amount AS amount FROM entities e JOIN items i ON i.entity_id = e.id
-- = Spj build=a61fc21ea3e002c2 refresh=0cc3db5a5fe8f06e chunk-units=04b83266e64a833f units=ff7780c7753e01b2
CREATE TABLE links (id BIGINT PRIMARY KEY, entity_id BIGINT NOT NULL, item_id BIGINT NOT NULL, kind VARCHAR(6) NOT NULL, CONSTRAINT fk_links_entity FOREIGN KEY (entity_id) REFERENCES entities (id) ON DELETE CASCADE, CONSTRAINT fk_links_item FOREIGN KEY (item_id) REFERENCES items (id) ON DELETE CASCADE)
CREATE VIEW v AS SELECT count(*) FROM links
-- = Global build=584001f4a38a10c0
CREATE VIEW links AS SELECT i.id AS id, e.name AS name, i.amount AS amount FROM entities e JOIN items i ON i.entity_id = e.id WHERE i.id >= 1
-- = Spj build=5db7e2011ae9b6ca refresh=73880a9bd7a776ec chunk-units=72499b22a2685288 units=dd9aeb568345c2ec
-- tests/upsert.rs
CREATE TABLE items (id INT PRIMARY KEY, cat_id INT NULL, grp VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NULL, tag VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NULL, amount DECIMAL(12,4) NULL, doc JSON NULL, tm TIME(3) NULL, note VARCHAR(100) NULL, KEY (cat_id), KEY (grp), KEY (tag))
CREATE VIEW v AS SELECT grp, COUNT(*) AS n, SUM(amount) AS total, MAX(tm) AS max_tm, MIN(note) AS first_note FROM items GROUP BY grp
-- = Grouped build=7d6277e01ec613cf refresh=0468b60c36a341f0 chunk-units=e43c35b2f8a0c2cc units=b9bdc09c42bfd0e1
CREATE TABLE cats (id INT PRIMARY KEY, code VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL, label VARCHAR(50) NULL)
CREATE VIEW v AS SELECT c.id, c.code, COUNT(i.id) AS n, SUM(i.amount) AS total FROM cats c LEFT JOIN items i ON i.cat_id = c.id GROUP BY c.id, c.code
-- = Grouped build=cd8cf1684cf4e9c5 refresh=b2a32431390bc07e chunk-units=0f42ef5ab72b250a units=3c913b23de8ba38a
CREATE VIEW v AS SELECT code, COUNT(*) AS n, MAX(id) AS last_id FROM cats WHERE id < 13 GROUP BY code
-- = Grouped build=4351314f6ecb0bfb refresh=e67376b28a635425 chunk-units=ac70053c7fcfd47d units=427fce82a7c794b5
CREATE VIEW v AS SELECT COUNT(*) AS n, SUM(amount) AS total FROM items GROUP BY cat_id
-- = Grouped build=106ec062531b8551 refresh=04935188c5e55981 chunk-units=9438169e28b76b83 units=2d5a69cae0819ff1
CREATE VIEW v AS SELECT tm, COUNT(*) AS n FROM items GROUP BY tm
-- = Grouped build=cc1b2fc6d2aede07 refresh=871cbcc6b4e08aab chunk-units=c2aa853d44ae0e47 units=abe159e98591505a
CREATE VIEW v AS SELECT amount, COUNT(*) AS n, MAX(id) AS last_id FROM items GROUP BY amount
-- = Grouped build=c6a3b464f88a4e05 refresh=eaa5890024ea3273 chunk-units=c51e85ac6a359889 units=682912d6eb1c6db1
CREATE VIEW v AS SELECT id, grp, amount, doc, tm FROM items WHERE amount > 0
-- = Spj build=5b307de2c1ad164c refresh=e5eb34aa6917f84e chunk-units=823c4f9c2bb3fdc4 units=8b80167dfa40b9c9
CREATE VIEW v AS SELECT i.id, i.note, i.amount, i.doc, i.tm, c.code, c.label FROM items i LEFT JOIN cats c ON c.id = i.cat_id
-- = Spj build=a550232808f0c327 refresh=69130c37950fef09 chunk-units=1d87de9837ef325e units=d0c0474d024972a6 keys=ae958541df689d34 hop=4598075ebd8b425d
CREATE VIEW v AS SELECT c.id AS cat, c.label, i.id AS item, i.amount, i.doc, i.tm FROM cats c JOIN items i ON i.tag = c.code
-- = Spj build=b73575d736f43590 refresh=8700942ade00f00b chunk-units=00e0e88d6a070df9 units=59e129e197ab504d keys=06a48e3a9df1d761 hop=585db8e43c58f00e
CREATE VIEW v AS SELECT c.id, c.code, i.id AS item_id, i.amount, i.note FROM cats c JOIN items i ON i.cat_id = c.id
-- = Spj build=ee809c1dfa9266b0 refresh=e9c930466fcce188 chunk-units=4bf1349093f3db06 units=b8024271360f1385
CREATE VIEW v AS SELECT COUNT(*) FROM items WHERE tag = 'k8'
-- = Global build=eba232a606dc02d3
-- tests/values.rs
CREATE TABLE bits (id BIGINT UNSIGNED PRIMARY KEY, g INT NULL, blb BLOB NULL, txt TEXT NULL, b8 BIT(8) NULL, b1 BIT(1) NULL, b64 BIT(64) NULL)
CREATE VIEW v AS SELECT id, g, blb, txt, b8, b1, b64 FROM bits
-- = Spj build=b51f399840220eec refresh=b7020a8ad9eb319e chunk-units=a1b7b0853b9ae974 units=898143b77a38eac4
CREATE VIEW v AS SELECT b8, COUNT(*) AS n, SUM(g) AS sg FROM bits GROUP BY b8
-- = Grouped build=2ca2ab0787b01bee refresh=58c63ccffb1c1d17 chunk-units=3d4d11ae380a3cf1 units=8e73bda37c0c5bd1
CREATE TABLE bit_labels (id INT PRIMARY KEY, b BIT(8) NULL, label VARCHAR(10) NOT NULL)
CREATE VIEW v AS SELECT o.id, o.b8 AS ob, k.label FROM bits o JOIN bit_labels k ON k.b = o.b8
-- = Spj build=33825535fca066dd refresh=f6e92200f2115b68 chunk-units=c6d6940e3a23df3c units=3d6c8e9e7a721f09 keys=e765d60de6d4fc7b hop=6afed5e9125f9ab4
CREATE TABLE flags (id INT PRIMARY KEY, a INT NULL, b INT NULL, f TINYINT NULL, v INT NULL)
CREATE VIEW v AS SELECT NOT f AS nf, COUNT(*) AS n, SUM(v) AS sv FROM flags GROUP BY NOT f
-- = Grouped build=6d7b11a9cc61ead9 refresh=116ca56345a75b82 chunk-units=b1b31feafc2ee33f units=3947f873c04dffb0 lookup=ce314252844558cd
CREATE VIEW v AS SELECT a > 1 AND b < 5 AS k, COUNT(*) AS n, SUM(v) AS sv FROM flags GROUP BY a > 1 AND b < 5
-- = Grouped build=96c9d74c55c5722d refresh=ea78b2fb4ccd9d48 chunk-units=ae21cbc206cf2e15 units=86b8a7c1bae31c2c lookup=31a9c4816d692972
CREATE VIEW v AS SELECT a = 1 OR b = 2 AS k, COUNT(*) AS n FROM flags GROUP BY a = 1 OR b = 2
-- = Grouped build=cb7fb27e01332402 refresh=810b29ce9c56c3ec chunk-units=e3fb3a43717dbfe8 units=dcff26f472ae08e9 lookup=3f05e91dec85f4ff
CREATE VIEW v AS SELECT a BETWEEN 2 AND 3 AS k, COUNT(*) AS n, MAX(v) AS mv FROM flags GROUP BY a BETWEEN 2 AND 3
-- = Grouped build=fe5be5847f24076a refresh=d7ea3021e2e3d9b7 chunk-units=b81127a726bad6fb units=f9a8b8f1ba056946 lookup=1568d9d6ee7a8285
CREATE TABLE tk (id INT PRIMARY KEY, t3 TIME(3) NULL, t6 TIME(6) NULL, t0 TIME NULL, v INT NULL)
CREATE VIEW v AS SELECT t3, COUNT(*) AS n, SUM(v) AS sv FROM tk GROUP BY t3
-- = Grouped build=39f55e2fdb980e26 refresh=8c3f308f8d8ca418 chunk-units=69587f8c9362b43d units=65131a2679ad9978
CREATE VIEW v AS SELECT t6, MAX(v) AS mv FROM tk GROUP BY t6
-- = Grouped build=a61ed9072dad4379 refresh=b1644655934bc628 chunk-units=d421ea41a14d4f0f units=3bf8451652e91e80
CREATE TABLE docs (id INT PRIMARY KEY, title VARCHAR(1000) CHARACTER SET utf8mb4 NOT NULL, t1 TEXT NULL, t2 TEXT NULL, t3 TEXT NULL, t4 TEXT NULL, n INT NULL)
CREATE VIEW v AS SELECT title, COUNT(*) AS c, SUM(n) AS s FROM docs GROUP BY title
-- = Grouped build=20f99748259c3fdb refresh=886a7b9e2d0ee88b chunk-units=7257eb407bb32810 units=016f275aceee9ca2
CREATE VIEW v AS SELECT t1, t2, t3, t4, COUNT(*) AS c FROM docs GROUP BY t1, t2, t3, t4
-- = Grouped build=4976f60f8fefaf96 refresh=06547da33d6a17d3 chunk-units=277d6addb8f10be0 units=8ee80968918fc165
CREATE TABLE lk (k VARCHAR(768) CHARACTER SET utf8mb4 NOT NULL PRIMARY KEY, v INT NULL)
CREATE VIEW v AS SELECT k, v FROM lk
-- = Spj build=401377caec564521 refresh=7cbb1de97c077df3 chunk-units=16fab42e0583d454 units=75f6f0c7972dfe35
CREATE TABLE zd (id INT PRIMARY KEY, d DATE NULL, dt DATETIME NULL, g INT NULL)
CREATE VIEW v AS SELECT id, d, dt, g FROM zd
-- = Spj build=8247180497ae56cd refresh=a5a120aa385a2ada chunk-units=094ff71385d94ac5 units=1ff750d3da8e67a9
CREATE VIEW v AS SELECT d, COUNT(*) AS n, MAX(dt) AS mdt FROM zd GROUP BY d
-- = Grouped build=408bca4ad658e43c refresh=75814814b53b784c chunk-units=b1e594eef4e24f0c units=f5be084db0624610
CREATE TABLE zref (id INT PRIMARY KEY, d DATE NULL, label VARCHAR(10) NOT NULL)
CREATE VIEW v AS SELECT z.id, r.label FROM zd z JOIN zref r ON r.d = z.d
-- = Spj build=b1d8343e28f77e02 refresh=3f613fa34d23b9b0 chunk-units=ee829228529cd00f units=1208430bc232dd13 keys=a5022c6e6dae217f hop=d40205f88cb827cb
CREATE VIEW v AS SELECT d, COUNT(*), MAX(dt) FROM zd GROUP BY d ORDER BY d
-- = Grouped build=ab687a2368ceb12a refresh=3b3762047e559446 chunk-units=b72ba2036987a3be units=f0a470898586119b
CREATE TABLE ev (id INT PRIMARY KEY, g INT NULL, ts TIMESTAMP(6) NULL DEFAULT NULL, ts0 TIMESTAMP NULL DEFAULT NULL)
CREATE VIEW v AS SELECT id, g, ts, ts0 FROM ev
-- = Spj build=22dc7724eba4b9c1 refresh=3a8b2c749e782dfd chunk-units=f6b55ca0f561c7eb units=4b7ff06fc21b4680
CREATE VIEW v AS SELECT ts, COUNT(*) AS n, SUM(g) AS sg FROM ev GROUP BY ts
-- = Grouped build=37c305b71eed7e0b refresh=3b4b5273e20f60ee chunk-units=6bd7f9668c931b48 units=3c795d01ddabddb2 lookup=97b32ae9d8a34e08
CREATE VIEW v AS SELECT id, g, UNIX_TIMESTAMP(ts), UNIX_TIMESTAMP(ts0) FROM ev ORDER BY id
-- = Full("non-deterministic function UNIX_TIMESTAMP") full=3eed3bfd17f25d4e
CREATE VIEW v AS SELECT UNIX_TIMESTAMP(ts), COUNT(*), SUM(g) FROM ev GROUP BY ts ORDER BY 1
-- = Full("non-deterministic function UNIX_TIMESTAMP") full=ef246fd42b548987
CREATE TABLE rci (id INT PRIMARY KEY, ci VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL, label VARCHAR(40) NOT NULL, KEY (ci))
CREATE TABLE tci (id BIGINT UNSIGNED PRIMARY KEY, ci VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL, i INT NULL, KEY (ci))
CREATE VIEW v AS SELECT t.id, t.ci, r.id AS rid, r.ci AS rci FROM tci t JOIN rci r ON r.ci = t.ci
-- = Spj build=7c067a5f2eb1f07b refresh=78eb843360d0d200 chunk-units=ec757f2dd087ea9d units=e31f25de8a5e0dc5 keys=33171d518fd41c7c hop=ff1934dad4660e4a
CREATE VIEW v AS SELECT r.label, COUNT(*) AS n, SUM(t.i) AS si FROM tci t JOIN rci r ON r.ci = t.ci GROUP BY r.label
-- = Grouped build=1b76b4c9dcad56e9 refresh=f8d486b198cce958 chunk-units=69c330e3f595bf9a units=19b6a4889937c357 lookup=97363209ce35a6f5 hop=d0caa6b87d82a6fa
CREATE TABLE o (id INT PRIMARY KEY, pid INT NULL, KEY (pid))
CREATE TABLE p (id INT PRIMARY KEY, e ENUM('a','b','c') NULL, s SET('x','y','z') NULL)
CREATE VIEW v AS SELECT o.id, p.e FROM o JOIN p ON p.id = o.pid WHERE p.e + 0 >= 2
-- = Spj build=3d9d79128217d41a refresh=471b654493485760 chunk-units=62155534842cd42b units=8b931330b24e22f6 keys=3208fa2b0b3fe9ea hop=e2ee3eefa7b9b8af
CREATE VIEW v AS SELECT o.id, p.e FROM o JOIN p ON p.id = o.pid WHERE p.e > 1
-- = Spj build=2ff3876ffb299a88 refresh=353245f86f822346 chunk-units=7c9dde3b4b3b97ec units=d1353a3a3b5c2617 keys=4010db6bb3c56529 hop=e2ee3eefa7b9b8af
CREATE VIEW v AS SELECT o.id, p.s FROM o JOIN p ON p.id = o.pid WHERE p.s & 4
-- = Spj build=1d5ab92f8abd7ffc refresh=c587ae6cbcd88568 chunk-units=b8171fbc4b0ea1f1 units=5e4e0d9cd090b362 keys=5b2b9c6f7f459276 hop=e2ee3eefa7b9b8af
CREATE VIEW v AS SELECT o.id, p.e FROM o JOIN p ON p.id = o.pid WHERE p.e = 'b'
-- = Spj build=a7cc0b59099c2b1f refresh=187607701a4ea8d8 chunk-units=5ed9ab888fe706f1 units=8cc9c624da1c4e54 keys=463d05ccd8e9fa0c hop=e2ee3eefa7b9b8af
CREATE TABLE tq (t1 TIME(1) NOT NULL PRIMARY KEY, t2 TIME(2) NULL, v INT NULL)
CREATE VIEW v AS SELECT t1, t2, v FROM tq
-- = Spj build=112f7dc6c9a79c67 refresh=bb7d7c596d580d64 chunk-units=718deb053aadc99b units=2639496ab35b619d
CREATE VIEW v AS SELECT t2, COUNT(*) AS n, SUM(v) AS sv FROM tq GROUP BY t2
-- = Grouped build=b74fab9603c7534b refresh=4191932ccff98723 chunk-units=c2acf2237741485f units=d3422400590a466c
CREATE TABLE entity (id INT PRIMARY KEY, b BINARY(4) NULL, g INT NULL, KEY k_b (b))
CREATE VIEW v AS SELECT id, b, g FROM entity
-- = Spj build=3601d283437684a9 refresh=9d8b714d2562bd10 chunk-units=4994325800c9b6c9 units=1b7312705f2d3675
CREATE VIEW v AS SELECT b, COUNT(*) AS n, SUM(g) AS sg FROM entity GROUP BY b
-- = Grouped build=99ca6d83b1f45b68 refresh=ac7227bcb8770ad9 chunk-units=55ecbe262ff0acfb units=6482964319ce0a1c
CREATE TABLE item (k BINARY(4) NOT NULL PRIMARY KEY, attr VARCHAR(10) NULL)
CREATE VIEW v AS SELECT e.id, e.b, i.attr FROM entity e JOIN item i ON i.k = e.b
-- = Spj build=063e37d25cca2020 refresh=0e1ad002c8785b53 chunk-units=275af18786f7634c units=080d71afb68bbaad keys=4e847c8cea20c5f1
CREATE TABLE link (id INT PRIMARY KEY, b VARBINARY(4) NULL, attr VARCHAR(10) NULL)
CREATE VIEW v AS SELECT l.id, l.attr, e.id AS eid FROM link l LEFT JOIN entity e ON e.b = l.b
-- = Spj build=b9da5f03876a34c3 refresh=a814a2b316eac5b9 chunk-units=9fc8d1e2c54621e5 units=a5307daed776651f keys=caf40c4052cdec9a
CREATE VIEW v AS SELECT k, attr FROM item
-- = Spj build=c1727b874e41d347 refresh=98642246af7207bf chunk-units=402e6cfbab9269f9 units=b34ef5c902131a92
CREATE VIEW v AS SELECT LEFT(b, 1) AS h, COUNT(*) AS n FROM link GROUP BY LEFT(b, 1)
-- = Grouped build=2431cd2910242431 refresh=5977fd0369b5d3b5 chunk-units=ea226c730e67ba10 units=98de4ca25b28781d lookup=64fd8b43e1797ce9
CREATE TABLE c (id INT PRIMARY KEY, pid INT, num INT, name VARCHAR(20), b VARCHAR(20) COLLATE utf8mb4_bin, ref INT, ts TIMESTAMP, dt DATETIME, big BIGINT UNSIGNED)
CREATE TABLE entity (id INT PRIMARY KEY, a VARCHAR(10) CHARACTER SET latin1 NULL, b CHAR(10) CHARACTER SET latin1 NULL, c VARCHAR(10) CHARACTER SET sjis NULL, d CHAR(150) CHARACTER SET sjis NULL, g INT NULL, KEY k_a (a), KEY k_c (c))
CREATE VIEW v AS SELECT id, a, b, c, d, g FROM entity
-- = Spj build=dd1e72795215e07d refresh=a3ec0a47ac12cd97 chunk-units=4994325800c9b6c9 units=1b7312705f2d3675
CREATE VIEW v AS SELECT g % 3 AS k, COUNT(*) AS n, GROUP_CONCAT(a ORDER BY id SEPARATOR '|') AS la, GROUP_CONCAT(c ORDER BY id SEPARATOR '|') AS lc FROM entity GROUP BY g % 3
-- = Grouped build=166b07221acbc862 refresh=e06d82f745efc96b chunk-units=c106421f83d6ac40 units=2de63b723cdbd811 lookup=853529363cb5e708
CREATE VIEW v AS SELECT MIN(id) AS k, COUNT(*) AS n, SUM(g) AS sg FROM entity GROUP BY a
-- = Grouped build=0974ec6860b9e463 refresh=066d52e523d4a454 chunk-units=10e3f5c32587038f units=d22a26a41719cd48 lookup=ada3f5fb8ad72f3f
CREATE VIEW v AS SELECT MIN(id) AS k, COUNT(*) AS n, MAX(LENGTH(d)) AS ld FROM entity GROUP BY c
-- = Grouped build=fe55d9ee592caa22 refresh=cc0b09e0606f9e21 chunk-units=26cc81bf00a49b2f units=21127993e757ce90 lookup=eaa4c8fc66718c19
CREATE TABLE item (attr VARCHAR(10) CHARACTER SET latin1 NOT NULL PRIMARY KEY, label VARCHAR(10) CHARACTER SET sjis NULL)
CREATE VIEW v AS SELECT e.id, e.a, i.attr, i.label FROM entity e JOIN item i ON i.attr = e.a
-- = Spj build=dfcaaf68a2cab079 refresh=ebcaa13cf93defb0 chunk-units=a722c075e26d84af units=383f0933ce3f0bb2 lookup=b94c789f6da6074d
CREATE VIEW v AS SELECT attr, label FROM item WHERE label <> '表'
-- = Spj build=4eeeee90985d34d2 refresh=825710d09e920039 chunk-units=69156c200623f213 units=9f35eab001b0a21d lookup=0fdb54a479038a48
CREATE VIEW v AS SELECT a, COUNT(*) AS n, SUM(g) AS sg FROM entity GROUP BY a
-- = Grouped build=8fc16a6bf6c1318d refresh=780bde30c7dcebb9 chunk-units=3db1a600f01f3e06 units=45d8a48aa3e85aae lookup=ada3f5fb8ad72f3f
-- tests/view_stats.rs
CREATE TABLE entity (id BIGINT PRIMARY KEY, grp INT NOT NULL, amount BIGINT NOT NULL)
CREATE VIEW v AS SELECT grp, SUM(amount) AS total, COUNT(*) AS n FROM entity GROUP BY grp
-- = Grouped build=66c6f618ba943857 refresh=d8db52fecbd2e37b chunk-units=99aada320ea5b728 units=2f47843987cd1271
-- tests/virtual_image_map.rs
CREATE TABLE t (id INT PRIMARY KEY, a INT NOT NULL, g INT AS (a + 1) VIRTUAL, s INT AS (a + 2) STORED, extra INT NULL)
CREATE VIEW v AS SELECT id, a, s FROM t
-- = Spj build=016271402347a135 refresh=2f2df082c3f4f4e0 chunk-units=757b1bcc08b56208 units=7be5af64387a45a5
CREATE VIEW v AS SELECT s, COUNT(*) AS n FROM t GROUP BY s
-- = Grouped build=101d0c8a49396f54 refresh=89308a207a28bbcc chunk-units=76e6428f0fe4966f units=318e1cb4209e2984 derive=3cd2eb263b1b602d
CREATE TABLE u (id INT PRIMARY KEY, k INT NOT NULL)
CREATE TABLE w (a INT NOT NULL, s INT AS (a + 1) STORED, v INT NOT NULL)
CREATE VIEW v AS SELECT u.id, w.v, w.s FROM u JOIN w ON w.v = u.k
-- = Spj build=cc7e319ec172f3d9 refresh=7127fba37e8407d1 chunk-units=11b0ebc90fb51a8d units=b3c54f893e20df1d keys=cd7ffc5aa28039f7 derive=d44a6559bc7946d7 hop=bc2c75795f72174b
CREATE TABLE p (id INT PRIMARY KEY, a INT NULL, g INT AS (a + 1) VIRTUAL, c INT NULL)
CREATE VIEW v AS SELECT id, g, c FROM p
-- = Spj build=66f5fe1996473d38 refresh=160d58e31d4a1a80 chunk-units=48e7853a378af3db units=0d4b50234043be06
CREATE VIEW v AS SELECT c, COUNT(*) AS n, SUM(g) AS sg FROM p GROUP BY c
-- = Grouped build=84d5bfaed3c8805a refresh=7c4260bc559e62a6 chunk-units=7be9aabaca9d706c units=21341b425911737e
CREATE TABLE t (id INT PRIMARY KEY, a INT NOT NULL, extra INT NULL)
CREATE VIEW v AS SELECT a, COUNT(*) AS n FROM t GROUP BY a
-- = Grouped build=dea0e562b1126dfb refresh=6d64806e71c2be00 chunk-units=0fbe9635a7a6fad7 units=fe9c0ec520979c26
CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL, score INT NOT NULL, g INT AS (score + 1) VIRTUAL, s INT AS (score + 2) STORED, extra INT NULL)
CREATE TABLE items (id INT PRIMARY KEY, entity_id INT NOT NULL, qty INT NOT NULL, g INT AS (qty + 1) VIRTUAL, s INT AS (qty + 2) STORED, extra INT NULL, FOREIGN KEY (entity_id) REFERENCES entities (id) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE VIEW v AS SELECT e.id AS eid, i.id AS iid, i.qty FROM entities e JOIN items i ON i.entity_id = e.id
-- = Spj build=dd74e9415b1e7419 refresh=1025ca2e6865f6c5 chunk-units=fed0eaaee6777422 units=12a9a7f99931629f
CREATE VIEW v AS SELECT i.qty, COUNT(*) AS n, SUM(i.qty * 2) AS d FROM items i GROUP BY i.qty
-- = Grouped build=1a76aba3a85392c8 refresh=760aaa0b1b8ceb1a chunk-units=050643e0eb47043e units=55d9ad217efee572 seed=b6e9a866e5c0be22
CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL)
CREATE VIEW v AS SELECT i.id AS iid, i.entity_id, i.extra, e.id AS eid, e.name FROM items i JOIN entities e ON i.entity_id = e.id
-- = Spj build=17d74effdd454d8d refresh=95cc37b21e19984c chunk-units=98bdca8bbf70507a units=4ad8b9be414b8402 keys=90f7d8b6499c02a7 hop=234de209f875e827
CREATE TABLE parts (id INT PRIMARY KEY, eid INT NOT NULL, qty INT NOT NULL, s INT AS (qty * 2) STORED, KEY (eid), KEY (s), FOREIGN KEY (eid) REFERENCES entities (id) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE VIEW v AS SELECT s, COUNT(*) AS n FROM parts GROUP BY s
-- = Grouped build=3c9cf5c536142aa3 refresh=e36816cafcf2594b chunk-units=bce10f4cd44f0ea8 units=0a44f95807822384 derive=e15eaf9c44576a6d seed=0128749b6bc41e64
-- tests/visibility.rs
CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL)
CREATE VIEW v AS SELECT id, v FROM t WHERE v % 2 = 0
-- = Spj build=05d3098999bf786d refresh=886d8b5dca6a0064 chunk-units=e4cd189b36e95542 units=cf1c43894180986e
-- tests/xa.rs
CREATE TABLE t (id INT PRIMARY KEY)
CREATE VIEW v AS SELECT COUNT(*) FROM t
-- = Global build=53c7bd9ca0362cbe
CREATE TABLE items (id INT PRIMARY KEY, grp VARCHAR(16) NOT NULL, qty INT NOT NULL)
CREATE VIEW v AS SELECT id, grp, qty FROM items
-- = Spj build=8673b8989bc0bb1e refresh=325247fabaf12c5b chunk-units=3277b33a78f62469 units=b1355ed87f02b2de
CREATE TABLE links (id INT PRIMARY KEY, item_id INT NOT NULL, tag VARCHAR(16) NOT NULL)
CREATE VIEW v AS SELECT id, item_id, tag FROM links
-- = Spj build=0a0656e343680d82 refresh=e4a14a53515096ba chunk-units=a3e85b70bc39c22b units=bf805db4148ceee1
CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, pos INT NOT NULL, note VARCHAR(64) NOT NULL, PRIMARY KEY (gid, eid))
CREATE VIEW v AS SELECT COUNT(DISTINCT gid) FROM links
-- = Global build=9243d4ff2969cf41
CREATE VIEW v AS SELECT gid, eid, pos, ROW_NUMBER() OVER w AS rn FROM links WINDOW w AS (PARTITION BY gid ORDER BY pos, eid)
-- = Grouped build=7d9319c4d35ed9cf refresh=1ada915a5800bd5c chunk-units=07d1201708473783 units=9c1d3f032118881b
CREATE VIEW v AS SELECT gid, eid, pos, SUM(pos) OVER w AS s FROM links WINDOW w AS (PARTITION BY gid)
-- = Grouped build=a7c3bda4dcfe0bbb refresh=f410da135ffdf3a9 chunk-units=07d1201708473783 units=9c1d3f032118881b
CREATE VIEW v AS SELECT gid, eid, pos, COUNT(*) OVER w AS n FROM links WINDOW w AS (PARTITION BY gid)
-- = Grouped build=a4576fd3546b0d81 refresh=5bb7400b774bdd45 chunk-units=07d1201708473783 units=9c1d3f032118881b
CREATE VIEW v AS SELECT gid, eid, pos, RANK() OVER w AS rnk FROM links WINDOW w AS (PARTITION BY gid ORDER BY pos DESC)
-- = Grouped build=78e525f6944d4e22 refresh=77861f93930c4053 chunk-units=07d1201708473783 units=9c1d3f032118881b
-- by hand: literals and names with escapes where an expression is moved into a new one
CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50), region_id INT)
CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, status VARCHAR(20), total DECIMAL(10,2), note TEXT)
CREATE VIEW v AS SELECT o.id, d.x FROM orders o LEFT JOIN (SELECT id, COALESCE(name, 'it\'s') AS x FROM customers) d ON d.id = o.customer_id
-- = Spj build=c23930b6b59bbd3a refresh=186c93e372ddd1dc chunk-units=203d2acedf21feb1 units=50c79b8fcc3e2a00 keys=eec43b2099664203 hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT o.id, d.x FROM orders o LEFT JOIN (SELECT id, COALESCE(name, 'a\\b') AS x FROM customers) d ON d.id = o.customer_id
-- = Spj build=67b1c837d84df353 refresh=d5b4b4364b98d081 chunk-units=203d2acedf21feb1 units=50c79b8fcc3e2a00 keys=eec43b2099664203 hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT o.id, d.x FROM orders o LEFT JOIN (SELECT id, COALESCE(name, 'end\\') AS x FROM customers) d ON d.id = o.customer_id
-- = Spj build=9c27d02ebbe1c4b4 refresh=3ace3ac734abf0ce chunk-units=203d2acedf21feb1 units=50c79b8fcc3e2a00 keys=eec43b2099664203 hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT o.id, d.x FROM orders o LEFT JOIN (SELECT id, COALESCE(name, 'l1\nl2') AS x FROM customers) d ON d.id = o.customer_id
-- = Spj build=8e43df652129ef86 refresh=3b069f57d7bc9ffd chunk-units=203d2acedf21feb1 units=50c79b8fcc3e2a00 keys=eec43b2099664203 hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT o.id, d.x FROM orders o LEFT JOIN (SELECT id, COALESCE(name, 'it''s') AS x FROM customers) d ON d.id = o.customer_id
-- = Spj build=5cb4b4d47238cb05 refresh=099c12df28cf4803 chunk-units=203d2acedf21feb1 units=50c79b8fcc3e2a00 keys=eec43b2099664203 hop=50b16e32ae35cfbb
CREATE TABLE `we``ird` (`i``d` INT PRIMARY KEY, v INT)
CREATE VIEW v AS SELECT o.id, d.x FROM orders o LEFT JOIN (SELECT `i``d` AS k, COALESCE(v, 0) AS x FROM `we``ird`) d ON d.k = o.customer_id
-- = Spj build=b2185a5f7194f160 refresh=d1bb40fd1c69ac1c chunk-units=50f58d7771ddb18c units=d50e9adecb5f70ec keys=d000d92c6db16bb4 hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT o.id, (SELECT COALESCE(c.name, 'a\\b') FROM customers c WHERE c.id = o.customer_id) AS n FROM orders o
-- = Spj build=12bed2d637ae6bed refresh=e16f3000741fcdc7 chunk-units=4340462e7d0812bd units=1dcab1a2df47c929 keys=7836952f1e4c7260 hop=50b16e32ae35cfbb
CREATE VIEW v AS SELECT o.id FROM orders o WHERE CONCAT(o.status, 'a\\b') IN (SELECT c.name FROM customers c)
-- = Spj build=004922f6ece8c0dd refresh=56fcf88af92a4359 chunk-units=cd986ea85b19ec6c units=bf6bd63dba5de12c lookup=2c84dbbef9a14299
CREATE VIEW v AS SELECT o.id FROM orders o WHERE CONCAT(o.status, 'it\'s') NOT IN (SELECT c.name FROM customers c)
-- = Spj build=1330464b3a436d77 refresh=929dd757bf7eb66f chunk-units=30095b4e4a5157f4 units=f387217515b4c9b0 lookup=526eeb726ff243e5
CREATE VIEW v AS SELECT o.id FROM orders o WHERE o.note LIKE 'x\_y' AND EXISTS (SELECT 1 FROM customers c WHERE c.region_id = o.customer_id AND c.name <> 'a\\b')
-- = Spj build=3660dd1e1c5b12c9 refresh=d99ff9846fe9d1de chunk-units=c320d84c6d5daa7c units=ee7f1cacbbec31fb lookup=eb2a06b94892455b
-- by hand: semi-joins over several tables, next to tables that are looked up
CREATE TABLE fl (id INT PRIMARY KEY, oid INT, kind INT, w INT)
CREATE TABLE ki (id INT PRIMARY KEY, grp INT, w INT)
CREATE VIEW v AS SELECT c.region_id, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id WHERE o.status = 'x' AND EXISTS (SELECT 1 FROM fl f, ki k WHERE k.id = f.kind AND f.oid = o.id) GROUP BY c.region_id
-- = Grouped build=6c1565c4b56a5575 refresh=edeb050a508961fa chunk-units=4bc6906137f878a2 units=4723615d41dc32a1 lookup=77a3ebfc0292b8d7 combination=89029d7cbd6dab8e hop=bd62d00633735c1f
CREATE VIEW v AS SELECT c.region_id, COUNT(*) AS n FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE EXISTS (SELECT 1 FROM fl f JOIN ki k ON k.id = f.kind WHERE f.oid = o.id) AND o.id NOT IN (SELECT w FROM ki WHERE grp = 2) GROUP BY c.region_id
-- = Full("group key on the NULL side of a LEFT JOIN") full=640820ccfccee51c
CREATE TABLE regions (id INT PRIMARY KEY, name VARCHAR(50))
CREATE VIEW v AS SELECT o.status, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id JOIN fl f ON f.oid = o.id JOIN ki k ON k.id = f.kind GROUP BY o.status
-- = Grouped build=ac534620a47170a9 refresh=503e3fa819046a85 chunk-units=20a8e93cc9c511e0 units=b25806e266d499aa lookup=20e80c1f6700c9c5 combination=6fe0a9f2cbfeb5d3 hop=642feb5f9be6c703
CREATE VIEW v AS SELECT o.status, COUNT(r.id) AS n FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id WHERE r.id IS NULL OR r.name <> 'x' GROUP BY o.status
-- = Grouped build=172718d6b076e718 refresh=371d60e5371f07ae chunk-units=9ef9598a46027f75 units=be7296f1de58937a lookup=7d4d89b40a0d7dc3 combination=d1b94a546b8f1f88 hop=c81640675ab4d019
CREATE VIEW v AS SELECT DISTINCT 1 AS one, 'x' AS two FROM orders
-- = Global build=3cb289f870c5b2f7
-- by hand: unaliased items, a TRUE of the user's own, names that need quotes
CREATE VIEW v AS SELECT id, IFNULL(total,0),total  +  1, CAST( total AS CHAR ), note FROM orders WHERE TRUE AND total>0
-- = Spj build=32aca2b6a73a0a86 refresh=6f2afb09a10c62d5 chunk-units=12d77043db7b33d7 units=3214911454a9c926
CREATE VIEW v AS SELECT customer_id, MAX( IFNULL(total,0) ) FROM orders GROUP BY customer_id HAVING COUNT( * )>1
-- = Grouped build=19f771a80eed817d refresh=2f3d813ece21aa39 chunk-units=e619b5fd10b30d68 units=609136bd0206386e
CREATE VIEW v (`a b`, `c``d`) AS SELECT id, total FROM orders -- note
-- = Spj build=8966361103aa8e1b refresh=07e7ba246c1757ee chunk-units=903bb4fe2aa98ddc units=7ad9676d729b58a0
CREATE VIEW v (a, b) AS SELECT DISTINCT id,   total FROM orders /* kept */ LIMIT 3
-- = Full("LIMIT without ORDER BY") full=8209394b5c2df6d0
-- by hand: a VIRTUAL column of every type that is converted, and STORED ones the images may leave out
CREATE TABLE gen_t (id INT PRIMARY KEY, a INT, b BIGINT, d DOUBLE, s VARCHAR(20), c10 VARCHAR(10) CHARACTER SET latin1 COLLATE latin1_bin, dt DATETIME(6), v8 TINYINT GENERATED ALWAYS AS (a + 1) VIRTUAL, v16 SMALLINT UNSIGNED GENERATED ALWAYS AS (a + 1) VIRTUAL, v24 MEDIUMINT GENERATED ALWAYS AS (a + 1) VIRTUAL, v64 BIGINT GENERATED ALWAYS AS (a * 2) VIRTUAL, u64 BIGINT UNSIGNED GENERATED ALWAYS AS (b * 2) VIRTUAL, vd INT GENERATED ALWAYS AS (d * 2) VIRTUAL, vbd BIGINT GENERATED ALWAYS AS (d * 2) VIRTUAL, vdec DECIMAL(10,2) GENERATED ALWAYS AS (a / 3) VIRTUAL, vdecu DECIMAL(10,2) UNSIGNED GENERATED ALWAYS AS (a / 3) VIRTUAL, vdbl DOUBLE GENERATED ALWAYS AS (a * 1.5) VIRTUAL, vdate DATE GENERATED ALWAYS AS (dt) VIRTUAL, vdt DATETIME(3) GENERATED ALWAYS AS (dt) VIRTUAL, vtm TIME(2) GENERATED ALWAYS AS (dt) VIRTUAL, vs VARCHAR(12) GENERATED ALWAYS AS (CONCAT(s, 'it\'s')) VIRTUAL, vc CHAR(5) GENERATED ALWAYS AS (UPPER(s)) VIRTUAL, vl LONGTEXT GENERATED ALWAYS AS (LOWER(s)) VIRTUAL, vn INT GENERATED ALWAYS AS (v8 * 10) VIRTUAL, st INT GENERATED ALWAYS AS (a % 10) STORED, sts VARCHAR(8) GENERATED ALWAYS AS (LEFT(s, 8)) STORED)
CREATE VIEW v AS SELECT id, v8, v16, v24, v64, u64, vd, vbd, vdec, vdecu, vdbl, vdate, vdt, vtm, vs, vc, vl, vn FROM gen_t
-- = Spj build=cd4334719a339762 refresh=b031711e494c6565 chunk-units=e371b0a99409a565 units=62d740a6ed408ce5
CREATE VIEW v AS SELECT vn + 1 AS k, COUNT(*) AS n FROM gen_t WHERE vs <> 'a\\b' GROUP BY vn + 1
-- = Grouped build=b202330636bbddc7 refresh=0adc1e01b8c2a4d2 chunk-units=4e6dfe5be1a386c2 units=872d79491aa4c570 lookup=01b50d6563ae9042
CREATE VIEW v AS SELECT st, sts, COUNT(*) AS n FROM gen_t GROUP BY st, sts
-- = Grouped build=02493aa675369ac8 refresh=833be0802318514f chunk-units=d0c0f0f494f7a1b0 units=30272a8f9c53dc5f derive=58a35cc2316e6530
CREATE VIEW v AS SELECT o.status, COUNT(*) AS n FROM orders o JOIN gen_t g ON g.st = o.customer_id AND g.sts = o.status AND g.c10 = o.note GROUP BY o.status
-- = Grouped build=a1a5b2f3ed49f282 refresh=8d7dbc71eec7c7b8 chunk-units=27351d079a3ebd30 units=b6e1c7d40c6391cc derive=424005eed8c3373a
CREATE VIEW v AS SELECT o.status COLLATE utf8mb4_bin AS k, COUNT(*) AS n FROM orders o JOIN gen_t g ON g.st = o.customer_id AND g.c10 = o.note GROUP BY o.status COLLATE utf8mb4_bin
-- = Grouped build=97be486de4fff457 refresh=4988b5774fadd67f chunk-units=7f3516424585fd8d units=64d391f4acaf5fec lookup=1ce09b2259f804e5 combination=ff59f89900f88e10 derive=1c9f22c88c8dcc76 hop=db1de1e8e76fc7dd
-- by hand: a chain of link tables and a cascade map
CREATE TABLE item_values (item_id INT NOT NULL, key_id INT NOT NULL, val VARCHAR(20), PRIMARY KEY (item_id, key_id), FOREIGN KEY (item_id) REFERENCES items (id) ON DELETE CASCADE)
CREATE TABLE items (id INT PRIMARY KEY, kind_id INT, owner_id INT)
CREATE VIEW v AS SELECT l.parent_id, i.id, MAX(v1.val) AS a, MAX(v2.val) AS b FROM items i JOIN item_links l ON l.child_id = i.id LEFT JOIN item_values v1 ON v1.item_id = i.id AND v1.key_id = 1 LEFT JOIN item_values v2 ON v2.item_id = i.id AND v2.key_id = 2 GROUP BY l.parent_id, i.id
-- = Grouped build=999d612192bab721 refresh=98a50ab144c65e46 chunk-units=534554878bf735d4 partial=64d98b9936c357f0 units=f8495166b855607a
CREATE VIEW v AS SELECT i.id, l.child_id, k.name FROM items i JOIN item_links l ON l.parent_id = i.id JOIN kinds k ON k.id = i.kind_id
-- = Spj build=cbff1f25d9960cf3 refresh=acb41509cb9eb53a chunk-units=07ef9da1d90b2062 units=300d0cfb1f27fcab keys=92889131da1f7dd9 hop=f3012a15587e12f3
CREATE VIEW v AS SELECT l.child_id, MAX(v.val) AS m, COUNT(*) AS n FROM item_links l JOIN items i ON i.id = l.parent_id JOIN item_values v ON v.item_id = i.id AND v.key_id IN (3, 4) GROUP BY l.child_id
-- = Grouped build=3248ccbca1491571 refresh=55cb14dab53aee04 chunk-units=5e427dc3f203e03c units=99d8a250dc546751 lookup=9071e97c77e15648 combination=1a44266921c2016f hop=d71a884d2fba0b57 seed=232f4aece6a1339d
CREATE VIEW v AS SELECT item_id, key_id, val FROM item_values WHERE key_id = 7
-- = Spj build=877ba641450b30d5 refresh=57f1c2348ad959e5 chunk-units=8f48d54440edfcdf units=f2334d1986a74f93 seed=fce23c195d4660bd
-- by hand: an operator weaker than `=` as the column of an IN subquery
CREATE TABLE flags (id INT PRIMARY KEY, a INT, b INT)
CREATE VIEW v AS SELECT o.id FROM orders o WHERE o.customer_id IN (SELECT f.a AND f.b FROM flags f)
-- = Spj build=8c040b2b8947d17d refresh=13f00ff1d232030c chunk-units=1a9eeeac21c7c2c9 units=f44578f163e84a94 lookup=6bda094b19a97f5f
CREATE VIEW v AS SELECT o.id FROM orders o WHERE o.customer_id NOT IN (SELECT NOT f.a OR f.b FROM flags f)
-- = Spj build=dc2c2975caff94c8 refresh=195043a949620747 chunk-units=4b7eb4b0e73d96bb units=68486e6af50eae12 lookup=1b2e3f8c8ed84c8b
CREATE VIEW v AS SELECT o.id FROM orders o WHERE (o.customer_id, o.id) IN (SELECT f.a BETWEEN 1 AND f.b, f.a > 1 FROM flags f)
-- = Spj build=e193deecb4d5ce02 refresh=595454a8666aea90 chunk-units=8e1948d4307a3e83 units=2d9fdf812e4e77f8 lookup=ffe35d3687577062
-- by hand: five tables that are all looked up, one of them in a subquery over two
CREATE TABLE a1 (id INT PRIMARY KEY, k INT, x VARCHAR(5))
CREATE TABLE a2 (id INT PRIMARY KEY, k INT, x VARCHAR(5))
CREATE TABLE a3 (id INT PRIMARY KEY, k INT, x VARCHAR(5))
CREATE TABLE a4 (id INT PRIMARY KEY, k INT, x VARCHAR(5))
CREATE TABLE a5 (id INT PRIMARY KEY, k INT, x VARCHAR(5))
CREATE TABLE a6 (id INT PRIMARY KEY, k INT, x VARCHAR(5))
CREATE VIEW v AS SELECT a1.x, COUNT(*) AS n FROM a1 JOIN a2 ON a2.k = a1.k LEFT JOIN a3 ON a3.k = a2.k AND a3.x <> 'no', a4 WHERE a4.k = a1.k AND a2.x > 'b' AND EXISTS (SELECT 1 FROM a5, a6 WHERE a5.k = a4.k AND a6.k = a5.id) GROUP BY a1.x
-- = Grouped build=3cff2bed0a22d9c2 refresh=bca2017c01983d53 chunk-units=b441410f919ecaaf units=62e08201914dbf77 lookup=1cbc38c07d8898e1 combination=703b08f10e1fc2c2 hop=0fbdffc40291583b
CREATE VIEW v AS SELECT a1.x, COUNT(a2.id) AS n FROM a1 LEFT JOIN a2 ON a2.k = a1.k JOIN a3 ON a3.k = a1.k JOIN a4 ON a4.k = a3.k WHERE (a2.id IS NULL OR a2.x > 'b') AND EXISTS (SELECT 1 FROM a5 WHERE a5.k = a4.k) AND a1.id NOT IN (SELECT a6.k FROM a6) GROUP BY a1.x
-- = Grouped build=358e2e0a1018eeb1 refresh=7d44c1dfcbe08afc chunk-units=c402a2ff07063efb units=fcccc30c475ac4d4 lookup=2bdbf4fcc95b1de7 combination=dc3fa0d328e47e88 hop=e87bddd81f80bf2b
