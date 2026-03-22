#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <stdint.h>
#include <sys/wait.h>
#include <pthread.h>
#define MAX_NUMBERS 1000000

typedef struct
{
    int down_t; // Read end of down pipe (receives data from parent)
    int up_t;   // Write end of up pipe (sends sorted data to parent)
    int len;    // Number of elements this worker should process
} req_arg_t;

void bubble_sort(int64_t *arr, int n);
void *worker(void *arg);
void parent_write(int down, int64_t *arr, int start, int len);
void parent_read(int up, int64_t **sorted_chunk, int *sizes, int len);
int64_t *merge(int64_t *a, int res_size, int64_t *b, int size_b);

int main(int argc, char *argv[])
{
    int N = 4; // default value of N if the program is invoked without the ‘-n’ parameter
    int use_threads = 0;

    if (argc == 1) // if no arguments provided, output name and SEAS login
    {
        fprintf(stderr, "Sivangi Chatterjee(chatter2@seas.upenn.edu)\n");
        return 0;
    }

    // Parsing command-line flags
    // -n <num>: specifies number of workers
    // -t: use threads instead of processes
    int opt;
    while ((opt = getopt(argc, argv, "n:t")) != -1)
    {
        switch (opt)
        {
        case 'n':
            N = atoi(optarg);
            if (N < 0) // output error is N is negative
            {
                fprintf(stderr, "Number of subprocesses ('%s') must be non-negative.\n", optarg);
                exit(EXIT_FAILURE);
            }
            break;
        case 't':
            use_threads = 1; // use threads instead of processes when -t is provided
            break;
        default:
            fprintf(stderr, "Invalid option or missing argument.\n");
            exit(EXIT_FAILURE);
        }
    }

    // Allocate array to hold all input numbers
    int64_t *arr = (int64_t *)malloc(sizeof(int64_t) * MAX_NUMBERS);
    int total = 0;
    if (!arr)
    {
        fprintf(stderr, "Memory allocation failed.\n");
        exit(EXIT_FAILURE);
    }

    // Reading all numbers into a single big array
    for (int i = optind; i < argc; i++)
    {
        FILE *fp = fopen(argv[i], "r");
        if (!fp)
        {
            fprintf(stderr, "Error opening file %s\n", argv[i]);
            free(arr);
            exit(EXIT_FAILURE);
        }
        char line[64];
        while (fgets(line, sizeof(line), fp))
        {
            if (total >= MAX_NUMBERS)
            {
                fprintf(stderr, "Maximum 1000000 numbers allowed.\n");
                fclose(fp);
                free(arr);
                exit(EXIT_FAILURE);
            }
            arr[total++] = strtoll(line, NULL, 10);
        }
        fclose(fp);
    }

    if (N == 0 || N == 1) // if N<1, no forking required
    {
        bubble_sort(arr, total);
        for (int i = 0; i < total; i++)
            printf("%ld\n", arr[i]);
        free(arr);
        return 0;
    }

    // Split work into N chunks
    // First 'remainder' workers get one extra element
    int chunk_size = total / N;
    int remainder = total % N;

    // Pipe arrays- down[i] for parent->child, up[i] for child->parent
    int down[N][2], up[N][2];

    // Arrays to store sorted results from each worker
    int64_t **sorted_chunks = (int64_t **)malloc(N * sizeof(int64_t *));
    int *sizes = (int *)malloc(N * sizeof(int));

    // THREAD
    if (use_threads)
    {
        pthread_t threads[N];
        req_arg_t args[N];
        int start = 0;

        // Creating all pipes and threads
        for (int i = 0; i < N; i++)
        {
            int len = chunk_size + (i < remainder ? 1 : 0);
            pipe(down[i]); // Create down pipe for this worker
            pipe(up[i]);   // Create up pipe for this worker

            // Thread only reads from down[i][0] and writes to up[i][1]
            args[i].down_t = down[i][0]; // Worker reads from down pipe
            args[i].up_t = up[i][1];     // Worker writes to up pipe
            args[i].len = len;

            // Creating worker thread
            pthread_create(&threads[i], NULL, worker, &args[i]);

            // Parent writes its chunk
            parent_write(down[i][1], arr, start, len);
            close(down[i][1]); // Close write end so worker gets EOF
            start += len;
        }

        // Reading sorted results from all workers before joining
        for (int i = 0; i < N; i++)
        {
            int len = chunk_size + (i < remainder ? 1 : 0);
            parent_read(up[i][0], &sorted_chunks[i], &sizes[i], len);
        }

        // Wait for all threads to complete
        for (int i = 0; i < N; i++)
            pthread_join(threads[i], NULL);
    }
    else // PROCESS
    {
        // Creating all pipes first
        for (int i = 0; i < N; i++)
        {
            pipe(down[i]);
            pipe(up[i]);
        }

        // Forking all children
        int start = 0;
        for (int i = 0; i < N; i++)
        {
            int len = chunk_size + (i < remainder ? 1 : 0);
            pid_t pid = fork();

            if (pid == 0)
            {
                // CHILD PROCESS
                for (int j = 0; j < N; j++)
                {
                    if (j == i)
                    {
                        close(down[j][1]); // Close write end of current down pipe
                        close(up[j][0]);   // Close read end of current up pipe
                    }
                    else
                    {
                        // Closing all ends of other children's pipes
                        close(down[j][0]);
                        close(down[j][1]);
                        close(up[j][0]);
                        close(up[j][1]);
                    }
                }

                // Reading numbers from parent via down pipe
                FILE *dr = fdopen(down[i][0], "r");
                int64_t *local = (int64_t *)malloc(sizeof(int64_t) * len);
                char line[64];
                int c = 0;
                while (fgets(line, sizeof(line), dr))
                    local[c++] = strtoll(line, NULL, 10);
                fclose(dr);

                // Sorting using bubble sort
                bubble_sort(local, c);

                // Writing sorted numbers back to parent via up pipe
                FILE *uw = fdopen(up[i][1], "w");
                for (int j = 0; j < c; j++)
                    fprintf(uw, "%ld\n", local[j]);
                fclose(uw);
                free(local);
                exit(0);
            }
            start += len;
        }

        // PARENT PROCESS

        // Closing all pipe ends that parent does not use
        for (int i = 0; i < N; i++)
        {
            close(down[i][0]);
            close(up[i][1]);
        }

        // Writing to all children
        start = 0;
        for (int i = 0; i < N; i++)
        {
            int len = chunk_size + (i < remainder ? 1 : 0);
            parent_write(down[i][1], arr, start, len);
            close(down[i][1]);
            start += len;
        }

        // Read sorted results from all children BEFORE waiting
        for (int i = 0; i < N; i++)
        {
            int len = chunk_size + (i < remainder ? 1 : 0);
            parent_read(up[i][0], &sorted_chunks[i], &sizes[i], len);
        }

        // Wait for all children to terminate
        for (int i = 0; i < N; i++)
            wait(NULL);
    }

    // MERGE PHASE
    // Merge all sorted chunks into a single sorted result
    int64_t *result = sorted_chunks[0];
    int res_size = sizes[0];
    for (int i = 1; i < N; i++)
    {
        int64_t *temp = merge(result, res_size, sorted_chunks[i], sizes[i]);
        free(result);
        free(sorted_chunks[i]);
        result = temp;
        res_size += sizes[i];
    }

    // Output final sorted result to stdout
    for (int i = 0; i < res_size; i++)
        printf("%ld\n", result[i]);

    // Clean up allocated memory
    free(result);
    free(sorted_chunks);
    free(sizes);
    free(arr);
    return 0;
}

// Writes 'len' numbers starting at 'start' index to the down pipe
void parent_write(int down, int64_t *arr, int start, int len)
{
    FILE *f = fdopen(down, "w");
    for (int j = 0; j < len; j++)
        fprintf(f, "%ld\n", arr[start + j]);
    fflush(f);
    fclose(f);
}

// Reads sorted numbers from up pipe into newly allocated array
void parent_read(int up, int64_t **sorted_chunk, int *sizes, int len)
{
    *sorted_chunk = (int64_t *)malloc(sizeof(int64_t) * len);
    FILE *f = fdopen(up, "r");
    char line[64];
    int idx = 0;
    while (fgets(line, sizeof(line), f))
        (*sorted_chunk)[idx++] = strtoll(line, NULL, 10);
    *sizes = idx;
    fclose(f);
}

// Thread worker- reads from pipe, sorts with bubble sort, writes back
void *worker(void *arg)
{
    req_arg_t *w = (req_arg_t *)arg;
    FILE *dr = fdopen(w->down_t, "r");
    int64_t *local = (int64_t *)malloc(sizeof(int64_t) * w->len);
    char line[64];
    int c = 0;
    while (fgets(line, sizeof(line), dr))
        local[c++] = strtoll(line, NULL, 10);
    fclose(dr);

    bubble_sort(local, c);

    FILE *uw = fdopen(w->up_t, "w");
    for (int j = 0; j < c; j++)
        fprintf(uw, "%ld\n", local[j]);
    fclose(uw);
    free(local);
    return NULL;
}

// Merges two sorted arrays into a new sorted array
int64_t *merge(int64_t *a, int res_size, int64_t *b, int size_b)
{
    int64_t *res = (int64_t *)malloc(sizeof(int64_t) * (res_size + size_b));
    int i = 0, j = 0, k = 0;
    while (i < res_size && j < size_b)
    {
        if (a[i] <= b[j])
            res[k++] = a[i++];
        else
            res[k++] = b[j++];
    }
    while (i < res_size)
        res[k++] = a[i++];
    while (j < size_b)
        res[k++] = b[j++];
    return res;
}

// Sorts array in-place using bubble sort algorithm
void bubble_sort(int64_t *arr, int n)
{
    for (int i = 0; i < n - 1; i++)
        for (int j = 0; j < n - i - 1; j++)
            if (arr[j] > arr[j + 1])
            {
                int64_t temp = arr[j];
                arr[j] = arr[j + 1];
                arr[j + 1] = temp;
            }
}