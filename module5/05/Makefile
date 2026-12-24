obj-m += netlink.o

all:
	make -C /lib/modules/$(shell uname -r)/build M=$(CURDIR) modules
	gcc user.c -o user

clean:
	make -C /lib/modules/$(shell uname -r)/build M=$(CURDIR) clean
	rm -f user