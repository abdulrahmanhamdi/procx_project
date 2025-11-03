#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/sem.h>
#include <sys/msg.h>
#include <string.h>
#include <time.h>
#include <sys/wait.h>
#include <signal.h>
#include <pthread.h>

#define SHM_KEY 0x1234
#define SEM_KEY 0x5678
#define MQ_KEY  0x9999

#define MSG_START 1
#define MSG_TERMINATE 2

typedef struct {
    pid_t pid;
    pid_t owner_pid;
    char command[256];
    int mode;       
    int status;     
    time_t start_time;
    int is_active;
} ProcessInfo;

typedef struct {
    ProcessInfo processes[50];
    int process_count;
} SharedData;

typedef struct {
    long msg_type;
    int command;
    pid_t sender_pid;
    pid_t target_pid;
} Message;

int shm_id, sem_id, mq_id;
SharedData *shared_data;
int monitor_running = 1;

void sem_lock() {
    struct sembuf op = {0, -1, 0};
    semop(sem_id, &op, 1);
}
void sem_unlock() {
    struct sembuf op = {0, 1, 0};
    semop(sem_id, &op, 1);
}

void init_ipc() {
    shm_id = shmget(SHM_KEY, sizeof(SharedData), IPC_CREAT | 0666);
    if (shm_id < 0) { perror("shmget"); exit(1); }

    shared_data = (SharedData *) shmat(shm_id, NULL, 0);
    if (shared_data == (void *) -1) { perror("shmat"); exit(1); }

    sem_id = semget(SEM_KEY, 1, IPC_CREAT | 0666);
    if (sem_id < 0) { perror("semget"); exit(1); }

    if (semctl(sem_id, 0, SETVAL, 1) == -1) {
        // Do not reinitialize if the semaphore already exists
        // perror("semctl");
        // exit(1);
    }

    mq_id = msgget(MQ_KEY, IPC_CREAT | 0666);
    if (mq_id < 0) { perror("msgget"); exit(1); }

    printf("✅ IPC systems initialized.\n");
}

void cleanup() {
    shmdt(shared_data);
    printf("\n[EXIT] Program terminated.\n");
}

void show_menu() {
    printf("\n╔════════════════════════════════════╗\n");
    printf("║         ProcX v1.0                 ║\n");
    printf("╠════════════════════════════════════╣\n");
    printf("║ 1. Start New Program               ║\n");
    printf("║ 2. List Running Programs           ║\n");
    printf("║ 3. Terminate Program               ║\n");
    printf("║ 0. Exit                            ║\n");
    printf("╚════════════════════════════════════╝\n");
}

void start_process() {
    char command[256];
    int mode;

    printf("Enter command to run (example: sleep 10): ");
    scanf(" %[^\n]", command);
    printf("Select mode (0: Attached, 1: Detached): ");
    scanf("%d", &mode);

    pid_t pid = fork();
    if (pid < 0) {
        perror("fork");
        return;
    }

    if (pid == 0) {
        if (mode == 1) { // Detached mode
            if(setsid() < 0) {
                perror("setsid");
                exit(1);
            }
        }
        
        // Use execvp instead of execl to handle complex commands
        char *args[64];
        char *token;
        int i = 0;
        
        token = strtok(command, " ");
        while(token != NULL) {
            args[i++] = token;
            token = strtok(NULL, " ");
        }
        args[i] = NULL;
        
        execvp(args[0], args);
        perror("execvp failed"); // If it reaches here, execution failed
        exit(1);
    } else {
        sem_lock();
        int index = shared_data->process_count;
        shared_data->processes[index].pid = pid;
        shared_data->processes[index].owner_pid = getpid();
        strcpy(shared_data->processes[index].command, command);
        shared_data->processes[index].mode = mode;
        shared_data->processes[index].status = 0;
        shared_data->processes[index].start_time = time(NULL);
        shared_data->processes[index].is_active = 1;
        shared_data->process_count++;
        sem_unlock();

        printf("[SUCCESS] Process started: PID %d\n", pid);

        Message msg;
        msg.msg_type = 1; // Use a fixed message type
        msg.command = MSG_START;
        msg.sender_pid = getpid();
        msg.target_pid = pid;
        msgsnd(mq_id, &msg, sizeof(Message) - sizeof(long), 0);
    }
}

void list_processes() {
    sem_lock();
    printf("\n╔════════════════════════════════════════════════════════════════════════════╗\n");
    printf("║ %-6s │ %-20s │ %-9s │ %-10s │ %-10s ║\n", "PID", "Command", "Mode", "Owner PID", "Duration");
    printf("╠════════════════════════════════════════════════════════════════════════════╣\n");

    int active_count = 0;
    for (int i = 0; i < shared_data->process_count; i++) {
        ProcessInfo p = shared_data->processes[i];
        if (p.is_active) {
            time_t elapsed = time(NULL) - p.start_time;
            printf("║ %-6d │ %-20s │ %-9s │ %-10d │ %-10lds ║\n",
                   p.pid, p.command,
                   p.mode == 1 ? "Detached" : "Attached",
                   p.owner_pid, elapsed);
            active_count++;
        }
    }
    if (active_count == 0) {
        printf("║ No active processes found.                                                 ║\n");
    }

    printf("╚════════════════════════════════════════════════════════════════════════════╝\n");
    sem_unlock();
}

void terminate_process() {
    pid_t pid;
    printf("Enter PID of process to terminate: ");
    scanf("%d", &pid);

    if (kill(pid, SIGTERM) == 0) {
        printf("[INFO] SIGTERM sent to process %d.\n", pid);

        // Do not change the state here; let the monitor thread
        // handle cleanup after confirming the process has ended.

        Message msg;
        msg.msg_type = 1; // Use the same message type
        msg.command = MSG_TERMINATE;
        msg.sender_pid = getpid();
        msg.target_pid = pid;
        msgsnd(mq_id, &msg, sizeof(Message) - sizeof(long), 0);

    } else {
        perror("kill error");
    }
}

void *monitor_func(void *arg) {
    while (monitor_running) {
        sleep(2); // Requirement: check every 2 seconds
        sem_lock();
        int process_changed = 0;
        for (int i = 0; i < shared_data->process_count; i++) {
            ProcessInfo *p = &shared_data->processes[i];
            if (p->is_active) {
                int status;
                pid_t result = waitpid(p->pid, &status, WNOHANG);
                if (result == p->pid) { // Process ended
                    p->status = 1;
                    p->is_active = 0;
                    printf("[MONITOR] Process %d ended.\n", p->pid);
                    process_changed = 1;
                }
            }
        }
        
        // --- (Optional) Remove finished processes ---
        if (process_changed) {
            int new_count = 0;
            ProcessInfo active_processes[50];
            for (int i = 0; i < shared_data->process_count; i++) {
                if (shared_data->processes[i].is_active) {
                    active_processes[new_count++] = shared_data->processes[i];
                }
            }
            // Copy cleaned list
            memcpy(shared_data->processes, active_processes, new_count * sizeof(ProcessInfo));
            shared_data->process_count = new_count;
        }
        // --- End optional part ---

        sem_unlock();
    }
    return NULL;
}

//
// -------------------------------------------------------------------
// -------------------- FIX for TEST 2 -------------------------------
// -------------------------------------------------------------------
//
void *ipc_listener_func(void *arg) {
    Message msg;
    pid_t self_pid = getpid(); // Get PID once at start

    while (1) {
        ssize_t r = msgrcv(mq_id, &msg, sizeof(Message) - sizeof(long), 0, 0); // type 0 to receive all messages
        if (r > 0) {
            
            // 1. Check if the message is from this process
            if (msg.sender_pid == self_pid) {
                // 2. If so, resend it to the queue
                msgsnd(mq_id, &msg, sizeof(Message) - sizeof(long), 0);
                
                // 3. Wait a bit to give other listeners time
                usleep(10000); // 10 milliseconds
                
                // 4. Continue to next loop (skip printing)
                continue;
            }

            // If here, it means the message is from another process
            printf("\n[IPC] Received message (sender=%d, self=%d)\n", msg.sender_pid, self_pid);
            if (msg.command == MSG_START)
                printf("[IPC] New process started: PID %d\n", msg.target_pid);
            else if (msg.command == MSG_TERMINATE)
                printf("[IPC] Process terminated: PID %d\n", msg.target_pid);
        }
    }
    return NULL;
}

int main() {
    init_ipc();

    pthread_t monitor_thread, ipc_thread;
    pthread_create(&monitor_thread, NULL, monitor_func, NULL);
    pthread_create(&ipc_thread, NULL, ipc_listener_func, NULL);

    int choice;
    while (1) {
        show_menu();
        printf("Your choice: ");
        if (scanf("%d", &choice) != 1) {
            // Clear invalid input
            while (fgetc(stdin) != '\n');
            choice = -1; // Mark as invalid selection
        }

        if (choice == 1) start_process();
        else if (choice == 2) list_processes();
        else if (choice == 3) terminate_process();
        else if (choice == 0) {
            
            //
            // -------------------------------------------------------------------
            // -------------------- FIX for TEST 3 -------------------------------
            // -------------------------------------------------------------------
            //
            printf("[EXIT] Terminating attached processes...\n");
            sem_lock();
            pid_t self_pid = getpid();
            for (int i = 0; i < shared_data->process_count; i++) {
                ProcessInfo *p = &shared_data->processes[i];
                
                // Triple condition from requirement 6.6
                if (p->is_active && p->mode == 0 && p->owner_pid == self_pid) {
                    printf("[EXIT] Sending SIGTERM to attached process %d\n", p->pid);
                    kill(p->pid, SIGTERM);
                }
            }
            sem_unlock();
            // --- End of fix ---

            monitor_running = 0;
            pthread_cancel(ipc_thread); // Force terminate listener thread
            pthread_join(monitor_thread, NULL); // Wait for monitor thread to end
            // pthread_join(ipc_thread, NULL); // Not needed after cancel
            cleanup();
            break;
        }
        else printf("Invalid selection!\n");
    }
    return 0;
}
