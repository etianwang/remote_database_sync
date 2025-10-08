# remote_database.py (UTC+0 时区优化版本)

import psycopg2
from psycopg2 import OperationalError
from typing import Optional, List, Tuple, Dict
import time

# =======================================================
# 📌 数据库连接配置
# =======================================================
DB_HOST = "pgm-gw8ffg06e16gfgcwho.pgsql.germany.rds.aliyuncs.com" 
DB_PORT = "5432"
DB_NAME = "postgres"
DB_USER = "Honsen_Admin" 
DB_PASSWORD = "!66778899HONSEN" 
CONNECT_TIMEOUT = 5


def get_connection() -> Optional[psycopg2.extensions.connection]:
    """尝试建立并返回一个 PostgreSQL 数据库连接对象，并设置会话时区为 UTC。"""
    conn = None
    try:
        conn = psycopg2.connect(
            host=DB_HOST,
            port=DB_PORT,
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD,
            connect_timeout=CONNECT_TIMEOUT
        )
        
        # 核心改动：设置本次会话的时区为 UTC
        with conn.cursor() as cursor:
            cursor.execute("SET timezone TO 'UTC';")
            conn.commit()
            
        return conn

    except OperationalError as e:
        print(f"PostgreSQL 连接失败: {e}")
        if conn: conn.close()
        return None
    except Exception as e:
        print(f"发生未知连接错误: {e}")
        if conn: conn.close()
        return None


def fetch_pg_table_names(conn: psycopg2.extensions.connection) -> List[str]:
    """查询并返回 PostgreSQL 中 'public' 模式下的所有表名。"""
    if not conn:
        return []
        
    query = """
    SELECT table_name
    FROM information_schema.tables
    WHERE table_schema = 'public' 
      AND table_type = 'BASE TABLE'
      AND table_name != 'sync_status' 
    ORDER BY table_name;
    """
    
    try:
        with conn.cursor() as cursor:
            cursor.execute(query)
            return [row[0] for row in cursor.fetchall()]
    except Exception as e:
        print(f"查询 PostgreSQL 表名时发生错误: {e}")
        return []


def create_status_table(conn: psycopg2.extensions.connection):
    """
    确保 'sync_status' 表存在，用于记录同步状态和时间。
    注意：这里的 last_sync_time 类型已改为 TIMESTAMPTZ。
    """
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS public.sync_status (
                    table_name TEXT PRIMARY KEY,
                    row_count BIGINT NOT NULL,
                    last_sync_time TIMESTAMP WITH TIME ZONE NOT NULL 
                );
            """)
            conn.commit()
            return True
    except Exception as e:
        print(f"创建状态记录表失败: {e}")
        return False


def get_table_status(conn: psycopg2.extensions.connection, table_names: List[str]) -> Dict[str, Dict]:
    """
    查询每个表的行数和上次同步时间。
    """
    if not table_names or not conn:
        return {}

    status_data = {}
    try:
        with conn.cursor() as cursor:
            # 1. 批量查询行数 (保持不变)
            row_count_queries = []
            for name in table_names:
                row_count_queries.append(f"SELECT '{name}' AS table_name, COUNT(*) AS row_count FROM \"{name}\"")
            
            combined_query = " UNION ALL ".join(row_count_queries)
            cursor.execute(combined_query)
            
            row_counts = {row[0]: row[1] for row in cursor.fetchall()}

            # 2. 查询上次同步时间
            if create_status_table(conn):
                # 显式使用 AT TIME ZONE 'UTC' 确保时间以 UTC 字符串格式返回
                cursor.execute("""
                    SELECT 
                        table_name, 
                        last_sync_time AT TIME ZONE 'UTC' 
                    FROM public.sync_status
                """)
                # 这里的 row[1] 已经是 datetime 对象，我们格式化它
                sync_times = {row[0]: row[1].strftime('%Y-%m-%d %H:%M:%S') for row in cursor.fetchall()}
            else:
                sync_times = {}

            # 3. 组合结果 (保持不变)
            for name in table_names:
                status_data[name] = {
                    "row_count": row_counts.get(name, 0),
                    "last_sync_time": sync_times.get(name, "N/A")
                }
                
    except Exception as e:
        print(f"查询表状态时发生错误: {e}")

    return status_data


def update_sync_status(conn: psycopg2.extensions.connection, table_name: str, row_count: int):
    """
    同步成功后，更新或插入表的同步状态和时间。
    """
    if not conn:
        return
    
    try:
        with conn.cursor() as cursor:
            # 使用 NOW() AT TIME ZONE 'UTC' 确保记录的是 UTC 时间
            cursor.execute("""
                INSERT INTO public.sync_status (table_name, row_count, last_sync_time)
                VALUES (%s, %s, NOW() AT TIME ZONE 'UTC')
                ON CONFLICT (table_name)
                DO UPDATE SET row_count = EXCLUDED.row_count, 
                              last_sync_time = NOW() AT TIME ZONE 'UTC';
            """, (table_name, row_count))
            conn.commit()
    except Exception as e:
        print(f"更新同步状态失败: {e}")
        conn.rollback()