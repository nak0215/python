import os
c='C:/Griffin Dropbox/Harada Tetsuro/nakashima/DB/frame.db'
d='D:/Griffin Dropbox/Harada Tetsuro/nakashima/DB/frame.db'
print('C exists:', os.path.exists(c), c)
print('D exists:', os.path.exists(d), d)
print('cwd:', os.getcwd())
print('cwd frame.db exists:', os.path.exists(os.path.join(os.getcwd(),'frame.db')))
print('resolved:', c if os.path.exists(c) else (d if os.path.exists(d) else os.path.join(os.getcwd(),'frame.db')))
