import psycopg, time
dsn="postgresql://postgres:111111@127.0.0.1:5432/dfc"
with psycopg.connect(dsn) as c:
    for i in range(3):
        r=c.execute("select role,scope,owner_instance_id,epoch,lease_until, now() from dfc_role_lease where role='node'").fetchall()
        print(i, r)
        time.sleep(3)
