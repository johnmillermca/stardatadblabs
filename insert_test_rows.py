import oracledb, sys

dsn = oracledb.makedsn("192.168.1.62", 30521, service_name="XEPDB1")
try:
    con = oracledb.connect(user="C##DBZUSER", password="Priya1982", dsn=dsn)
except Exception as e:
    print("CONNECT ERROR:", e, flush=True)
    sys.exit(1)

cur = con.cursor()

# LOYALTY_TIER_V2 and TEST_COL_A_R3 are Oracle NUMBER cols (largeint) — use int or None
rows = [
    (93000000001, "Jane", "Doe",  "jane.doe@example.com", "555-867-5309",  "Austin",  "US", "GOLD",   5000.0, "Y", 100, "en", 1, 1),
    (93000000002, "Bob",  "Smith","bob.smith@corp.io",    "2125550199",    "Chicago", "US", "SILVER", 2500.0, "Y",  50, "en", 2, 2),
    (93000000003, "Ali",  "Khan", "ali@payments.net",     "00442079460958","London",  "GB", "BRONZE", 1000.0, "Y",  25, "en", 3, 3),
]

sql = """INSERT INTO CACHE_TESTING.CUSTOMERS
  (CUSTOMER_ID,FIRST_NAME,LAST_NAME,EMAIL,PHONE,CITY,COUNTRY_CODE,TIER,
   CREDIT_LIMIT,IS_ACTIVE,CREATED_AT,UPDATED_AT,LOYALTY_SCORE,PREFERRED_LANG,
   LAST_LOGIN_AT,LOYALTY_TIER_V2,TEST_COL_A_R3)
VALUES (:1,:2,:3,:4,:5,:6,:7,:8,:9,:10,
        CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,:11,:12,CURRENT_TIMESTAMP,:13,:14)"""

for r in rows:
    try:
        cur.execute(sql, r)
        print(f"Inserted CUSTOMER_ID={r[0]}", flush=True)
    except Exception as e:
        print(f"INSERT ERROR for {r[0]}: {e}", flush=True)

con.commit()
print("Committed.", flush=True)
cur.close()
con.close()
