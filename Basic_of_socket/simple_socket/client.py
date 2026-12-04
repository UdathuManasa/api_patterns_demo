import socket

# create a socket for client

c = socket.socket()

name = input("Enter your name : ")
#ip address of server and port number we wants to connect
c.connect(('localhost',9999))
c.send(bytes(name,'utf-8'))


print(c.recv(1024).decode()) # b'Welcome to our channel' -> after decode -> Welcome to our channel


'''
Enter your name : Manasa
Welcome to our channel

'''