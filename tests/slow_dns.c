#include <dlfcn.h>
#include <fcntl.h>
#include <netdb.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

int getaddrinfo(const char *node, const char *service,
                const struct addrinfo *hints, struct addrinfo **result) {
    if (node && strcmp(node, "slow-backend.invalid") == 0) {
        int fd = open(getenv("WSSMUX_DNS_STARTED"), O_WRONLY | O_APPEND | O_CREAT, 0600);
        if (fd < 0 || write(fd, ".", 1) != 1 || close(fd) != 0)
            _exit(70);
        // Simulate a system lookup that outlives every application deadline.
        for (;;)
            pause();
    }

    int (*system_lookup)(const char *, const char *, const struct addrinfo *,
                         struct addrinfo **) = dlsym(RTLD_NEXT, "getaddrinfo");
    if (!system_lookup)
        _exit(71);
    return system_lookup(node, service, hints, result);
}
