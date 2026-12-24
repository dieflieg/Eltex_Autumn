// Source - https://stackoverflow.com/a/27782733
// Posted by K_K, modified by community. See post 'Timeline' for change history
// Retrieved 2026-05-05, License - CC BY-SA 3.0

#include <linux/module.h>
#include <net/sock.h>
#include <linux/netlink.h>
#include <linux/skbuff.h>
#include <net/net_namespace.h>
#include <linux/string.h>

#define NETLINK_USER 31
#define USER_MSG_TYPE  0x10 /* свой тип сообщения вместо NLMSG_DONE */

static struct sock *nl_sk = NULL;

// обработчик входящего сообщения
static void hello_nl_recv_msg(struct sk_buff *skb)
{
    struct nlmsghdr *nlh;
    struct sk_buff *skb_out;
    int pid, msg_size, res;
    const char *msg = "Hello from kernel";

    printk(KERN_INFO "Entering: %s\n", __func__);
    if (!skb) return;

    nlh = nlmsg_hdr(skb);
    if (!nlmsg_ok(nlh, skb->len)) {
        printk(KERN_ERR "Invalid netlink message\n");
        return;
    }

    printk(KERN_INFO "Netlink received msg payload: %s\n", (char *)nlmsg_data(nlh));

    pid = nlh->nlmsg_pid;
    if (pid == 0) {
        printk(KERN_ERR "Sender pid is 0, abort\n");
        return;
    }

    msg_size = strlen(msg) + 1;  /* включаем завершающий '\0' */

    skb_out = nlmsg_new(msg_size, GFP_KERNEL);
    if (!skb_out) {
        printk(KERN_ERR "Failed to allocate new skb\n");
        return;
    }

    nlh = nlmsg_put(skb_out, 0, 0, USER_MSG_TYPE, msg_size, 0);
    if (!nlh) {
        printk(KERN_ERR "nlmsg_put failed\n");
        nlmsg_free(skb_out);
        return;
    }
    
    NETLINK_CB(skb_out).dst_group = 0; /* unicast */
    memcpy(nlmsg_data(nlh), msg, msg_size);

    res = nlmsg_unicast(nl_sk, skb_out, pid);

    if (res < 0)
        printk(KERN_INFO "Error while sending bak to user\n");
}

static struct netlink_kernel_cfg cfg = {
   .groups  = 0,
   .input = hello_nl_recv_msg,
};

static int __init hello_init(void)
{

    printk("Entering: %s\n", __FUNCTION__);
    nl_sk = netlink_kernel_create(&init_net, NETLINK_USER, &cfg);

    // nl_sk = netlink_kernel_create(&init_net, NETLINK_USER, 0, hello_nl_recv_msg,
    //                              NULL, THIS_MODULE);
    if (!nl_sk)
    {
        printk(KERN_ALERT "Error creating socket.\n");
        return -ENOMEM;
    }

    return 0;
}

static void __exit hello_exit(void)
{

    printk(KERN_INFO "exiting hello module\n");
    if (nl_sk) 
        netlink_kernel_release(nl_sk);
}
module_init(hello_init);
module_exit(hello_exit);

MODULE_LICENSE("GPL");
MODULE_DESCRIPTION("lab5: netlink-socket kernel module");