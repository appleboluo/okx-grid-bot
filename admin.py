"""
设置网页端管理员账号（在服务器上运行）：

    cd ~/okx_grid_bot && .venv/bin/python admin.py

输入用户名和密码（密码输入时屏幕上不显示）。密码只以加密摘要保存在 data/control/admin.json，
不需要重启服务；改密码后，所有已登录的浏览器都要重新登录。
"""
import getpass
import sys

import webgate


def main():
    a = webgate.load_admin()
    print("设置网页端管理员账号" + (f"（当前用户名：{a['username']}，将被替换）" if a else ""))
    user = input("用户名：").strip()
    if not user or len(user) > 64 or any(c.isspace() for c in user):
        print("用户名不能为空、不能有空格")
        sys.exit(1)
    pw = getpass.getpass("密码（至少 10 位，建议字母+数字+符号）：")
    if len(pw) < 10:
        print("密码太短，至少 10 位")
        sys.exit(1)
    if getpass.getpass("再输一次密码：") != pw:
        print("两次输入的密码不一样")
        sys.exit(1)
    webgate.set_admin(user, pw)
    print("✅ 已设置。用浏览器打开网页端，用这个账号登录。")


if __name__ == "__main__":
    main()
