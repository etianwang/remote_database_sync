# main.py - 生产级 SQLite 到 PostgreSQL 同步脚本 (v2.1 时区优化, 界面美化)

import sys
import sqlite3
import time
import re
from PyQt6.QtWidgets import (
    QApplication, QWidget, QVBoxLayout, QHBoxLayout, 
    QLabel, QPushButton, QLineEdit, QTextEdit, 
    QFileDialog
)
from PyQt6.QtCore import QThread, pyqtSignal, Qt
from PyQt6.QtGui import QIcon, QFont # 导入 QIcon 用于设置图标
from typing import List, Dict
import psycopg2

# 导入自定义的数据库连接模块和新增函数
from remote_database import get_connection, fetch_pg_table_names, get_table_status, update_sync_status, create_status_table

# =======================================================
# 📌 SQLite 到 PostgreSQL 生产级类型映射 (时区优化)
# =======================================================
TYPE_MAP = {
    # 整数类型
    'INT': 'BIGINT', 'INTEGER': 'BIGINT', 'TINYINT': 'SMALLINT',
    'SMALLINT': 'SMALLINT', 'MEDIUMINT': 'INTEGER', 'BIGINT': 'BIGINT',
    'INT2': 'SMALLINT', 'INT8': 'BIGINT', 
    
    # 浮点数/小数
    'REAL': 'DOUBLE PRECISION', 'DOUBLE': 'DOUBLE PRECISION', 'FLOAT': 'DOUBLE PRECISION', 
    'NUMERIC': 'NUMERIC', 'DECIMAL': 'NUMERIC',
    
    # 字符串/文本
    'TEXT': 'TEXT', 'VARCHAR': 'TEXT', 'CLOB': 'TEXT',
    
    # 日期和时间 (改为 TIMESTAMPTZ)
    'DATE': 'DATE',
    'DATETIME': 'TIMESTAMP WITH TIME ZONE', # 优化为带时区的时间戳
    'TIMESTAMP': 'TIMESTAMP WITH TIME ZONE', # 优化为带时区的时间戳
    
    # 二进制/布尔
    'BLOB': 'BYTEA', 'BOOLEAN': 'BOOLEAN',
}

def map_sqlite_type_to_pg(sqlite_type: str) -> str:
    """根据SQLite类型字符串查找最合适的PostgreSQL类型"""
    if not sqlite_type:
        return 'TEXT'
    clean_type = re.sub(r'\(.*\)', '', sqlite_type).strip().upper()
    return TYPE_MAP.get(clean_type, 'TEXT') 


# =======================================================
# 📌 线程工作类：查询远程数据库状态（StatusWorker, 保持与时区无关的逻辑不变）
# =======================================================
class StatusWorker(QThread):
    connection_status = pyqtSignal(bool, float) 
    pg_table_status = pyqtSignal(dict)          
    
    def __init__(self):
        super().__init__()

    def run(self):
        start_time = time.time()
        pg_conn = get_connection()
        end_time = time.time()
        duration = end_time - start_time
        
        if pg_conn is None:
            self.connection_status.emit(False, duration)
            return

        self.connection_status.emit(True, duration)
        
        create_status_table(pg_conn)
        table_names = fetch_pg_table_names(pg_conn)
        status_data = get_table_status(pg_conn, table_names)
        
        self.pg_table_status.emit(status_data)
        pg_conn.close()


# =======================================================
# 📌 线程工作类：处理所有耗时的数据库操作（SyncWorker, 保持与时区无关的逻辑不变）
# =======================================================
class SyncWorker(QThread):
    connection_status = pyqtSignal(bool, float) 
    status_update = pyqtSignal(str, str)        
    sync_finished = pyqtSignal(str)             
    
    def __init__(self, sqlite_path):
        super().__init__()
        self.sqlite_path = sqlite_path

    def run(self):
        # 1. 测试远程数据库连接 (用于同步启动)
        start_time = time.time()
        pg_conn = get_connection()
        end_time = time.time()
        duration = end_time - start_time
        
        if pg_conn is None:
            self.connection_status.emit(False, duration)
            return

        self.connection_status.emit(True, duration)
        
        # 2. 确保状态表存在
        if not create_status_table(pg_conn):
            self.sync_finished.emit("❌ 无法创建状态记录表，同步终止。")
            pg_conn.close()
            return
            
        # 3. 执行同步操作
        self.sync_data(pg_conn)

        pg_conn.close()

    def sync_data(self, pg_conn):
        """同步本地 SQLite 数据到远程 PostgreSQL (覆盖模式)"""
        self.status_update.emit("正在连接本地 SQLite...", "Info")
        
        try:
            local_conn = sqlite3.connect(self.sqlite_path)
            local_cursor = local_conn.cursor()
            
            local_cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%';")
            local_tables = [t[0] for t in local_cursor.fetchall()]
            
            if not local_tables:
                self.sync_finished.emit("❌ 本地数据库中没有找到任何用户表，同步取消。")
                return

            pg_cursor = pg_conn.cursor()
            pg_tables = fetch_pg_table_names(pg_conn)
            
            for table_name in local_tables:
                self.status_update.emit(f"-> 正在同步表: {table_name}", "Info")
                local_cursor.execute(f"SELECT * FROM \"{table_name}\"")
                rows = local_cursor.fetchall()
                
                columns = [desc[0] for desc in local_cursor.description]
                cols_str = ', '.join(f'"{c}"' for c in columns)
                placeholders = ', '.join(['%s'] * len(columns))

                if table_name in pg_tables:
                    pg_cursor.execute(f'TRUNCATE TABLE "public"."{table_name}" RESTART IDENTITY CASCADE;')
                else:
                    self.status_update.emit(f"  > 远程表 '{table_name}' 不存在，正在创建...", "Warning")
                    local_cursor.execute(f"PRAGMA table_info(\"{table_name}\")")
                    col_info = local_cursor.fetchall()
                    col_defs = []
                    for cid, name, type_str, notnull, dflt_value, pk in col_info:
                        pg_type = map_sqlite_type_to_pg(type_str) 
                        def_str = f'"{name}" {pg_type}'
                        if notnull: def_str += ' NOT NULL'
                        if pk == 1:
                            if cid == 0 and 'BIGINT' in pg_type: def_str = f'"{name}" SERIAL PRIMARY KEY'
                            else: def_str += ' PRIMARY KEY'
                        col_defs.append(def_str)

                    create_table_sql = f'CREATE TABLE "public"."{table_name}" ({", ".join(col_defs)});'
                    
                    try:
                        pg_cursor.execute(create_table_sql)
                        pg_conn.commit()
                        self.status_update.emit(f"  > 表 '{table_name}' 创建成功。", "Success")
                    except Exception as e:
                        pg_conn.rollback()
                        self.sync_finished.emit(f"❌ 远程表 '{table_name}' 创建失败: {e}")
                        return

                row_count = len(rows)
                if row_count > 0:
                    insert_sql = f'INSERT INTO "public"."{table_name}" ({cols_str}) VALUES ({placeholders});'
                    pg_cursor.executemany(insert_sql, rows)
                    
                    pg_conn.commit()
                    self.status_update.emit(f"  > 表 '{table_name}' 插入 {row_count} 条数据成功。", "Success")
                    
                    update_sync_status(pg_conn, table_name, row_count)
                else:
                    self.status_update.emit(f"  > 表 '{table_name}' 为空，跳过数据插入。", "Warning")
                    update_sync_status(pg_conn, table_name, 0)

            local_conn.close()
            self.sync_finished.emit("🎉 所有本地数据已成功同步到远程数据库 (覆盖模式)。")

        except sqlite3.Error as e:
            self.sync_finished.emit(f"❌ 本地 SQLite 数据库操作失败: {e}")
        except psycopg2.Error as e:
            pg_conn.rollback() 
            self.sync_finished.emit(f"❌ 远程 PostgreSQL 数据库同步失败: {e}")
        except Exception as e:
            self.sync_finished.emit(f"❌ 同步过程中发生未知错误: {e}")


# =======================================================
# 📌 主界面类 (UI逻辑和样式更新)
# =======================================================
class SyncApp(QWidget):
    def __init__(self):
        super().__init__()
        # 设置标题和图标
        self.setWindowTitle("SQLite - RDS PostgreSQL 数据库同步工具 (v2.1 UTC) - 弘盛机电非洲")
        self.setWindowIcon(QIcon('database.png')) # 假设图标文件在脚本同目录下
        
        self.setGeometry(100, 100, 800, 650) # 稍微增加高度
        self.init_ui()
        self.worker = None 
        self.status_worker = None
        
        # 应用样式表
        self.setStyleSheet(self._get_stylesheet())

    def _get_stylesheet(self):
        """定义 PyQt6 的 QStyleSheet (CSS-like) 样式"""
        return """
        QWidget {
            background-color: #f5f5f5; /* 浅灰背景 */
            color: #333333; /* 深色文本 */
            font-family: 'Arial', 'Microsoft YaHei', sans-serif;
            font-size: 10pt;
        }
        QLabel {
            font-weight: 500;
            padding: 5px 0;
        }
        QTextEdit, QLineEdit {
            border: 1px solid #c0c0c0; /* 柔和边框 */
            border-radius: 6px;
            padding: 8px;
            background-color: white;
            box-shadow: 1px 1px 3px #e0e0e0;
        }
        QPushButton {
            background-color: #007bff; /* 主蓝色 */
            color: white;
            border: none;
            border-radius: 8px; /* 圆角更大 */
            padding: 10px 15px;
            font-weight: bold;
            min-height: 35px; /* 增加高度 */
            transition: background-color 0.2s;
        }
        QPushButton:hover {
            background-color: #0056b3;
        }
        QPushButton:disabled {
            background-color: #cccccc;
            color: #666666;
        }
        /* 同步按钮：绿色强调 */
        #SyncButton { 
            background-color: #28a745; 
            font-size: 12pt;
        }
        #SyncButton:hover {
            background-color: #1e7e34;
        }
        /* 测试连接按钮：青色强调 */
        #TestConnButton {
            background-color: #17a2b8; 
        }
        #TestConnButton:hover {
            background-color: #117a8b;
        }
        /* 日志和状态区域 */
        #LogText, #StatusTables {
            border: 1px solid #b0b0b0;
            background-color: #ffffff; 
            font-family: 'Consolas', 'Courier New', monospace; /* 等宽字体保证对齐 */
            font-size: 9pt;
            border-radius: 6px;
            padding: 5px;
        }
        /* 分隔线标题 */
        QLabel[text^="---"] {
            font-weight: bold;
            color: #555555;
            margin-top: 15px;
            margin-bottom: 5px;
            border-bottom: 2px solid #dddddd;
            padding-bottom: 5px;
            font-size: 11pt;
        }
        """

    def init_ui(self):
        main_layout = QVBoxLayout()
        main_layout.setSpacing(10) # 增加控件间距
        main_layout.setContentsMargins(20, 20, 20, 20) # 增加边距
        
        # --- 文件选择区 (File Selection - 已是水平布局，无需修改) ---
        file_layout = QHBoxLayout()
        self.file_label = QLabel("本地 SQLite 文件:")
        self.file_path_edit = QLineEdit("请选择本地 SQLite 数据库文件...")
        self.file_path_edit.setReadOnly(True)
        
        self.select_button = QPushButton("选择文件")
        self.select_button.clicked.connect(self.select_sqlite_file)
        
        file_layout.addWidget(self.file_label)
        file_layout.addWidget(self.file_path_edit)
        file_layout.addWidget(self.select_button)
        main_layout.addLayout(file_layout)

        # --- 远程数据库状态区 ---
        main_layout.addWidget(QLabel("--- 远程数据库状态 ---"))
        self.status_db_layout = QVBoxLayout()
        
        self.status_conn = QLabel("连接状态: 未测试")
        self.status_conn.setStyleSheet("color: blue; font-weight: bold; font-size: 11pt;")
        self.status_db_layout.addWidget(self.status_conn)
        
        self.status_time = QLabel("连接耗时: N/A")
        self.status_db_layout.addWidget(self.status_time)
        
        # 核心改动 1: 状态表 (QTextEdit) 和 测试按钮 (QPushButton) 放在一行
        status_h_layout = QHBoxLayout()
        
        self.status_tables = QTextEdit("远程表状态: 待检查")
        self.status_tables.setReadOnly(True)
        # 保持最大高度限制，以节省垂直空间给日志区域
        self.status_tables.setMaximumHeight(200) 
        self.status_tables.setObjectName("StatusTables") 
        
        self.test_conn_button = QPushButton("立即测试远程连接 (并刷新状态)")
        self.test_conn_button.clicked.connect(self.start_connection_test)
        self.test_conn_button.setObjectName("TestConnButton") 
        
        status_h_layout.addWidget(self.status_tables, 1) # 状态文本框占据大部分空间 (Stretch 1)
        status_h_layout.addWidget(self.test_conn_button) # 按钮占据固定宽度 (Stretch 0)

        self.status_db_layout.addLayout(status_h_layout) # 添加新的水平布局
        
        main_layout.addLayout(self.status_db_layout)

        # --- 数据同步操作区 ---
        # 核心改动 2: 将标题标签和同步按钮放在一行
        sync_h_layout = QHBoxLayout()
        
        # 使用单独的 QLabel 作为标题，方便样式命中
        self.sync_label_header = QLabel("--- 数据同步操作 ---") 
        
        self.sync_button = QPushButton("🚀 开始同步 (覆盖模式)")
        self.sync_button.setObjectName("SyncButton") # 设置ID
        self.sync_button.setEnabled(False) 
        self.sync_button.clicked.connect(self.start_sync)

        sync_h_layout.addWidget(self.sync_label_header, 1) # 头部标题占据大部分空间 (Stretch 1)
        sync_h_layout.addWidget(self.sync_button) # 按钮占据固定宽度 (Stretch 0)
        
        main_layout.addLayout(sync_h_layout)
        
        # --- 操作日志区 ---
        main_layout.addWidget(QLabel("--- 操作日志 ---"))
        self.log_text = QTextEdit()
        self.log_text.setReadOnly(True)
        self.log_text.setObjectName("LogText") # 设置ID
        # log_text 放在最后，会占据所有剩余垂直空间
        main_layout.addWidget(self.log_text)

        self.setLayout(main_layout)

    # --- UI 槽函数 (保持不变) ---
    def select_sqlite_file(self):
        file_name, _ = QFileDialog.getOpenFileName(self, "选择 SQLite 数据库文件", "", "SQLite Database (*.db *.sqlite *.sqlite3)")
        if file_name:
            self.file_path_edit.setText(file_name)
            self.log_text.append(f"<span style='color:green;'>[INFO] 已选择文件: {file_name}</span>")
            self.sync_button.setEnabled(False) 
            self.status_conn.setText("连接状态: 待测试")
            self.status_conn.setStyleSheet("color: blue; font-weight: bold; font-size: 11pt;")
            self.status_time.setText("连接耗时: N/A")
            self.status_tables.setText("远程表状态: 待检查")


    def start_connection_test(self):
        sqlite_path = self.file_path_edit.text()
        if not sqlite_path or "请选择" in sqlite_path:
            self.log_text.append("<span style='color:red;'>[ERROR] 请先选择本地 SQLite 数据库文件!</span>")
            return
            
        self.sync_button.setEnabled(False)
        self.test_conn_button.setEnabled(False)
        self.status_tables.clear()
        self.log_text.append("<span style='color:blue;'>[INFO] 正在启动远程连接测试和状态刷新...</span>")

        self.status_worker = StatusWorker()
        self.status_worker.connection_status.connect(self.handle_connection_result)
        self.status_worker.pg_table_status.connect(self.display_pg_status)
        self.status_worker.start()
        
    def start_sync(self):
        sqlite_path = self.file_path_edit.text()
        self.sync_button.setEnabled(False)
        self.test_conn_button.setEnabled(False)
        self.log_text.clear()
        self.log_text.append("<span style='color:blue;'>[INFO] 开始执行数据同步 (覆盖模式)...</span>")

        self.worker = SyncWorker(sqlite_path)
        self.worker.connection_status.connect(self.handle_sync_start_result)
        self.worker.status_update.connect(self.update_log_status)
        self.worker.sync_finished.connect(self.handle_sync_finished)
        
        self.worker.start()


    def handle_connection_result(self, success: bool, duration: float):
        self.test_conn_button.setEnabled(True)
        self.status_time.setText(f"连接耗时: {duration:.3f} 秒")
        if success:
            self.status_conn.setText("连接状态: ✅ 成功")
            self.status_conn.setStyleSheet("color: green; font-weight: bold; font-size: 11pt;")
            self.log_text.append("<span style='color:green;'>[SUCCESS] 远程数据库连接测试成功。</span>")
            self.sync_button.setEnabled(True) 
        else:
            self.status_conn.setText("连接状态: ❌ 失败")
            self.status_conn.setStyleSheet("color: red; font-weight: bold; font-size: 11pt;")
            self.log_text.append("<span style='color:red;'>[FAILURE] 远程数据库连接失败，请检查配置或安全组。</span>")
            self.sync_button.setEnabled(False)

    def handle_sync_start_result(self, success: bool, duration: float):
        self.status_time.setText(f"连接耗时: {duration:.3f} 秒")
        if not success:
            self.sync_button.setEnabled(True)
            self.test_conn_button.setEnabled(True)
            self.status_conn.setText("连接状态: ❌ 失败 (同步终止)")
            self.status_conn.setStyleSheet("color: red; font-weight: bold; font-size: 11pt;")
            self.log_text.append("<span style='color:red;'>[FAILURE] 远程连接失败，同步终止。</span>")


    def display_pg_status(self, status_data: Dict[str, Dict]):
        output = []
        if status_data:
            # Note: We use HTML in QTextEdit for better formatting
            output.append("<style>table {width: 100%; border-collapse: collapse;} th, td {padding: 8px; text-align: left; border: 1px solid #e0e0e0;}</style>")
            output.append("<table><tr><th>表名</th><th>行数</th><th>最后同步时间 (UTC+0)</th></tr>")
            
            for table_name, data in status_data.items():
                sync_time = data['last_sync_time']
                time_color = '#28a745' if sync_time != 'N/A' else '#6c757d'
                output.append(
                    f"<tr>"
                    f"<td><b>{table_name}</b></td>"
                    f"<td align='right'>{data['row_count']:,}</td>" 
                    f"<td style='color:{time_color}'>{sync_time}</td>"
                    f"</tr>"
                )
            output.append("</table>")
            self.status_tables.setText("\n".join(output))
        else:
            self.status_tables.setText("远程表状态: 暂无用户表")
            self.status_tables.setStyleSheet("color: green;")
            
    def update_log_status(self, text: str, type: str):
        if type == "Info":
            color = '#007bff'
        elif type == "Warning":
            color = '#ffc107'
        elif type == "Success":
            color = '#28a745'
        else:
            color = '#dc3545'
            
        self.log_text.append(f"<span style='color:{color};'>[{type.upper()}] {text}</span>")


    def handle_sync_finished(self, message: str):
        self.sync_button.setEnabled(True)
        self.test_conn_button.setEnabled(True)
        
        if "❌" in message:
            self.log_text.append(f"<span style='color:red;'>{message}</span>")
            self.status_conn.setText("连接状态: ❌ 同步失败")
            self.status_conn.setStyleSheet("color: red; font-weight: bold; font-size: 11pt;")
        else:
            self.log_text.append(f"<span style='color:green;'>{message}</span>")
            self.status_conn.setText("连接状态: ✅ 同步成功")
            self.status_conn.setStyleSheet("color: green; font-weight: bold; font-size: 11pt;")
            # 刷新状态
            self.start_connection_test() 

# =======================================================
# 📌 应用入口
# =======================================================
if __name__ == "__main__":
    app = QApplication(sys.argv)
    window = SyncApp()
    window.show()
    sys.exit(app.exec())
