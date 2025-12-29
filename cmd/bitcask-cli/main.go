package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
	"strings"

	httpclient "github.com/aixiasang/bitcask/http/client"
)

func main() {
	var (
		serverURL = flag.String("server", "http://localhost:8080", "server address")
	)
	flag.Parse()

	client := httpclient.New(*serverURL)

	// Check server connection
	if err := client.Health(); err != nil {
		fmt.Printf("cannot connect to server %s: %v\n", *serverURL, err)
		os.Exit(1)
	}

	fmt.Printf("Connected to %s\n", *serverURL)
	fmt.Println("Enter command (help for help, quit to exit):")

	scanner := bufio.NewScanner(os.Stdin)
	redis := client.Redis()

	for {
		fmt.Print("> ")
		if !scanner.Scan() {
			break
		}

		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		parts := strings.Fields(line)
		cmd := strings.ToUpper(parts[0])
		args := parts[1:]

		switch cmd {
		case "QUIT", "EXIT":
			fmt.Println("Bye!")
			return

		case "HELP":
			printHelp()

		// KV operations
		case "GET":
			if len(args) != 1 {
				fmt.Println("Usage: GET <key>")
				continue
			}
			value, err := client.Get(args[0])
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Printf("\"%s\"\n", value)
			}

		case "SET":
			if len(args) < 2 {
				fmt.Println("Usage: SET <key> <value>")
				continue
			}
			value := strings.Join(args[1:], " ")
			if err := client.Put(args[0], value); err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Println("OK")
			}

		case "DEL":
			if len(args) != 1 {
				fmt.Println("Usage: DEL <key>")
				continue
			}
			if err := client.Delete(args[0]); err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Println("(integer) 1")
			}

		case "KEYS":
			prefix := ""
			if len(args) > 0 {
				prefix = args[0]
			}
			keys, err := client.Keys(prefix, 100)
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				for i, k := range keys {
					fmt.Printf("%d) \"%s\"\n", i+1, k)
				}
				if len(keys) == 0 {
					fmt.Println("(empty list)")
				}
			}

		case "STAT":
			stat, err := client.Stat()
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Printf("key_num: %.0f\n", stat["key_num"])
				fmt.Printf("data_file_num: %.0f\n", stat["data_file_num"])
				fmt.Printf("disk_size: %.0f bytes\n", stat["disk_size"])
				fmt.Printf("reclaimable_size: %.0f bytes\n", stat["reclaimable_size"])
			}

		case "MERGE":
			if err := client.Merge(); err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Println("OK")
			}

		// Redis commands
		case "PING":
			pong, err := redis.Ping()
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Printf("\"%s\"\n", pong)
			}

		case "INCR":
			if len(args) != 1 {
				fmt.Println("Usage: INCR <key>")
				continue
			}
			val, err := redis.Incr(args[0])
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Printf("(integer) %d\n", val)
			}

		case "DECR":
			if len(args) != 1 {
				fmt.Println("Usage: DECR <key>")
				continue
			}
			val, err := redis.Decr(args[0])
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Printf("(integer) %d\n", val)
			}

		case "HSET":
			if len(args) < 3 {
				fmt.Println("Usage: HSET <key> <field> <value>")
				continue
			}
			added, err := redis.HSet(args[0], args[1], strings.Join(args[2:], " "))
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Printf("(integer) %d\n", added)
			}

		case "HGET":
			if len(args) != 2 {
				fmt.Println("Usage: HGET <key> <field>")
				continue
			}
			value, err := redis.HGet(args[0], args[1])
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else if value == "" {
				fmt.Println("(nil)")
			} else {
				fmt.Printf("\"%s\"\n", value)
			}

		case "HGETALL":
			if len(args) != 1 {
				fmt.Println("Usage: HGETALL <key>")
				continue
			}
			all, err := redis.HGetAll(args[0])
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				i := 1
				for k, v := range all {
					fmt.Printf("%d) \"%s\"\n", i, k)
					fmt.Printf("%d) \"%s\"\n", i+1, v)
					i += 2
				}
				if len(all) == 0 {
					fmt.Println("(empty hash)")
				}
			}

		case "LPUSH":
			if len(args) < 2 {
				fmt.Println("Usage: LPUSH <key> <value> [value ...]")
				continue
			}
			length, err := redis.LPush(args[0], args[1:]...)
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Printf("(integer) %d\n", length)
			}

		case "RPUSH":
			if len(args) < 2 {
				fmt.Println("Usage: RPUSH <key> <value> [value ...]")
				continue
			}
			length, err := redis.RPush(args[0], args[1:]...)
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Printf("(integer) %d\n", length)
			}

		case "LRANGE":
			if len(args) != 3 {
				fmt.Println("Usage: LRANGE <key> <start> <stop>")
				continue
			}
			var start, stop int64
			fmt.Sscanf(args[1], "%d", &start)
			fmt.Sscanf(args[2], "%d", &stop)
			values, err := redis.LRange(args[0], start, stop)
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				for i, v := range values {
					fmt.Printf("%d) \"%s\"\n", i+1, v)
				}
				if len(values) == 0 {
					fmt.Println("(empty list)")
				}
			}

		case "SADD":
			if len(args) < 2 {
				fmt.Println("Usage: SADD <key> <member> [member ...]")
				continue
			}
			added, err := redis.SAdd(args[0], args[1:]...)
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Printf("(integer) %d\n", added)
			}

		case "SMEMBERS":
			if len(args) != 1 {
				fmt.Println("Usage: SMEMBERS <key>")
				continue
			}
			members, err := redis.SMembers(args[0])
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				for i, m := range members {
					fmt.Printf("%d) \"%s\"\n", i+1, m)
				}
				if len(members) == 0 {
					fmt.Println("(empty set)")
				}
			}

		case "TTL":
			if len(args) != 1 {
				fmt.Println("Usage: TTL <key>")
				continue
			}
			ttl, err := redis.TTL(args[0])
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Printf("(integer) %d\n", ttl)
			}

		case "TYPE":
			if len(args) != 1 {
				fmt.Println("Usage: TYPE <key>")
				continue
			}
			typeName, err := redis.Type(args[0])
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Println(typeName)
			}

		case "EXISTS":
			if len(args) < 1 {
				fmt.Println("Usage: EXISTS <key> [key ...]")
				continue
			}
			count, err := redis.Exists(args...)
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Printf("(integer) %d\n", count)
			}

		default:
			// Try generic Redis command execution
			result, err := redis.Execute(cmd, args...)
			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				printResult(result)
			}
		}
	}
}

func printHelp() {
	fmt.Print(`Bitcask CLI Commands:

Basic Operations:
  GET <key>                 - get value
  SET <key> <value>         - set value
  DEL <key>                 - delete key
  KEYS [prefix]             - list all keys
  STAT                      - view statistics
  MERGE                     - trigger merge operation

Redis Commands:
  PING                      - test connection
  INCR/DECR <key>           - increment/decrement counter
  HSET <key> <field> <val>  - set hash field
  HGET <key> <field>        - get hash field
  HGETALL <key>             - get all hash fields
  LPUSH/RPUSH <key> <val>   - list insert
  LRANGE <key> <start> <stop> - list range
  SADD <key> <member>       - set add
  SMEMBERS <key>            - set members
  TTL <key>                 - get TTL
  TYPE <key>                - get key type
  EXISTS <key>              - check if key exists

Other:
  HELP                      - show help
  QUIT/EXIT                 - exit
`)
}

func printResult(result interface{}) {
	switch v := result.(type) {
	case nil:
		fmt.Println("(nil)")
	case string:
		fmt.Printf("\"%s\"\n", v)
	case float64:
		if v == float64(int64(v)) {
			fmt.Printf("(integer) %d\n", int64(v))
		} else {
			fmt.Printf("%g\n", v)
		}
	case []interface{}:
		if len(v) == 0 {
			fmt.Println("(empty list)")
			return
		}
		for i, item := range v {
			fmt.Printf("%d) ", i+1)
			printResult(item)
		}
	case map[string]interface{}:
		if len(v) == 0 {
			fmt.Println("(empty hash)")
			return
		}
		i := 1
		for k, val := range v {
			fmt.Printf("%d) \"%s\"\n", i, k)
			fmt.Printf("%d) ", i+1)
			printResult(val)
			i += 2
		}
	default:
		fmt.Printf("%v\n", v)
	}
}
