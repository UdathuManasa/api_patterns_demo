import socket

# server socket - two params 
# type of network we are working witn it is ipv4 or ipv6 . default = ipv4
# type connection tcp or udp . default = tcp
s = socket.socket()
print('Socket Created')

# server socket this will accept connection  with ip address but we want port number
# bind server socket  here it need to pass ip address , port . localhost is ip address
# port number range 0 -> 65535 . 
s.bind(('localhost',9999))
# we need to start listening to the clients and wait for client to connect
#  lets got for three connection . three clients waiting for connection
# At one point how many clients you want to connect
# if have 4th connection its refused or it will wait as buffer = 3
s.listen(3)
print('waiting for connection')

# Server continuosly listeneing to all clients and process every request
# so you while loop to listen infinitely
while True:
    # client socket and address
    c,addr = s.accept()
    name = c.recv(1024).decode()
    print('Connected with ',addr,name)
    c.send(b'Welcome to our channel')
    c.close()


''' ouptut: 
Socket Created
waiting for connection
Connected with  ('127.0.0.1', 63297) Manasa    #port number of client = 63297

'''

'''
Error I faced
1.
    c.send('Welcome to our channel')
    ~~~~~~^^^^^^^^^^^^^^^^^^^^^^^^^^
TypeError: a bytes-like object is required, not 'str'


'''