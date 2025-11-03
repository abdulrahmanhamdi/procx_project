procx: procx.c
	gcc -pthread procx.c -o procx

clean:
	rm -f procx