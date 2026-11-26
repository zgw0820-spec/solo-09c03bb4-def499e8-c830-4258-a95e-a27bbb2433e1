"""本地测试引导：用 pgserver 内嵌的真实 PostgreSQL 16 拉起临时实例，
执行仓库里的 db/init/01_init.sql，再把 app.main 指向它。

仅用于本机无 Docker 环境下的端到端验证；Docker Compose 仍是标准交付方式。
"""
import os
import sys
import tempfile
import warnings
from pathlib import Path

warnings.filterwarnings("ignore")

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "app"))

_init_sql = (ROOT / "db" / "init" / "01_init.sql").read_text()


def start_server():
    import pgserver
    pgdata = tempfile.mkdtemp(prefix="gw_pg_")
    srv = pgserver.get_server(pgdata, cleanup_mode="stop")
    # pgserver 默认只有 postgres 超级用户；建立与 compose 一致的 ops 角色和 gateway 库
    admin = srv.get_uri()
    import psycopg
    with psycopg.connect(admin, autocommit=True) as c:
        c.execute("CREATE ROLE ops LOGIN PASSWORD 'ops' SUPERUSER")
        c.execute("CREATE DATABASE gateway OWNER ops")
    dsn = srv.get_uri("gateway")
    # 用 ops 角色连接（unix socket 上 trust，密码无所谓），执行仓库初始化脚本
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(_init_sql)
    os.environ["DATABASE_URL"] = dsn
    return srv, dsn


if __name__ == "__main__":
    srv, dsn = start_server()
    print("embedded postgres ready:", dsn)
