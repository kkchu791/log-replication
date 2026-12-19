package main

import (
	"fmt"
	"log"
	"os"
	"time"
)

type Node struct {
	name        string
	stateM      []string
	commitIndex int
	lastApplied int
	logs        []string
	peers       map[string]*Node
	matchIdx    map[string]int
	nextIdx     map[string]int
	AppendReqCh chan AppendReq
	AppendResCh chan AppendRes
	MsgCh       chan Msg
}

type Msg struct {
	command string
}
type AppendReq struct {
	prevLogIdx   int
	entries      []string
	nodeName     string
	leaderCommit int
}
type AppendRes struct {
	success  bool
	matchIdx int
	nodeName string
}

func process(n Node) {
	path := fmt.Sprint(n.name, ".log")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0666)
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()

	for {
		select {
		case msg := <-n.MsgCh:
			//write to logfile
			f.WriteString(msg.command)

			fmt.Printf("Node %s wrote to log file: %s \n", n.name, msg.command)

			// write to logs state in-memory copy
			n.logs = append(n.logs, msg.command)

			fmt.Printf("Node %s wrote to in-memory log state: %s \n", n.name, msg.command)

			// leader broadcast append entries to the followers
			fmt.Printf("Node %s broadcasts append entries to its peers \n", n.name)
			for _, peer := range n.peers {

				nextIdx := n.nextIdx[peer.name]
				prevLogIdx := nextIdx - 1
				entries := n.logs[nextIdx-1:] // uses optimistic (nextIdx - 1) to send entries

				app := AppendReq{
					prevLogIdx:   prevLogIdx,
					entries:      entries,
					nodeName:     n.name,
					leaderCommit: n.commitIndex,
				}

				peer.AppendReqCh <- app
			}
		case app := <-n.AppendReqCh:
			fmt.Printf("Node %s recieved append entry from Node %s. \n Append entry shows: %s \n", n.name, app.nodeName, app)
			var success bool
			if app.prevLogIdx <= len(n.logs) {
				success = true

				for _, entry := range app.entries {
					fmt.Println(entry, "was recieved by follower: ", n.name)

					// log it to their file
					f.WriteString(entry)

					// update the follower's in-memory log state
					n.logs = append(n.logs, entry)
				}

				// sends back an append res to the leader
				leader := n.peers[app.nodeName]

				matchIdx := app.prevLogIdx + len(app.entries)
				appRes := AppendRes{
					success:  success,
					nodeName: n.name,
					matchIdx: matchIdx,
				}

				fmt.Println("appRes: ", appRes)
				leader.AppendResCh <- appRes
			} else {
				success = false
				fmt.Println("need to write logic for if the leader overshot the estimate")
			}
		case appRes := <-n.AppendResCh:
			fmt.Printf("leader %s recieved appendRes %s \n", n.name, appRes)

			if appRes.success {
				// update leader's followers matchIdx if its lower than the append Respond match Index
				if n.matchIdx[appRes.nodeName] < appRes.matchIdx {
					//leaders matchIdx becomes what it got from append response
					n.matchIdx[appRes.nodeName] = appRes.matchIdx
					// leaders nextIdx becomes one up from the append response matchIdx
					n.nextIdx[appRes.nodeName] = appRes.matchIdx + 1

					// check leaders matchIdx and nextIdx state updated correctly
					fmt.Printf("leader's matchIdx is now: %d \n", n.matchIdx[appRes.nodeName])
					fmt.Printf("leader's nextIdx is now: %d \n", n.nextIdx[appRes.nodeName])

					// leader needs to know if its gotten a majority
					// only when leader gets a majorityy, then you update the state machine?
					// TODO: need to write out this logic. skipping for now

					// updateing the leaders commitIdx
					// not using majority at this moment
					n.commitIndex = appRes.matchIdx

					//leader appends logs to its state machine
					n.stateM = append(n.stateM, n.logs[n.lastApplied:n.commitIndex]...)

					// update lastApplied since its now caught up
					n.lastApplied = n.commitIndex
				}
			}
		}
	}
}

func main() {
	nodeA := Node{
		name:        "A",
		stateM:      make([]string, 0),
		commitIndex: 0,
		lastApplied: 0,
		logs:        make([]string, 0),
		matchIdx:    make(map[string]int, 0),
		nextIdx:     make(map[string]int, 0),
		AppendReqCh: make(chan AppendReq, 10),
		AppendResCh: make(chan AppendRes, 10),
		MsgCh:       make(chan Msg, 10),
		peers:       make(map[string]*Node),
	}

	nodeB := Node{
		name:        "B",
		stateM:      make([]string, 0),
		commitIndex: 0,
		lastApplied: 0,
		logs:        make([]string, 0),
		matchIdx:    make(map[string]int, 0),
		nextIdx:     make(map[string]int, 0),
		AppendReqCh: make(chan AppendReq, 10),
		AppendResCh: make(chan AppendRes, 10),
		MsgCh:       make(chan Msg, 10),
		peers:       make(map[string]*Node),
	}

	nodeA.peers["B"] = &nodeB
	nodeB.peers["A"] = &nodeA

	// instantiate the leader state for nodeA
	nodeA.matchIdx["B"] = 0
	nodeA.nextIdx["B"] = 1

	// start the nodes up
	go process(nodeA)
	go process(nodeB)

	// send a message to leader
	nodeA.MsgCh <- Msg{command: "Beep"}

	// send another message to leader
	time.Sleep(2000 * time.Millisecond)
	nodeA.MsgCh <- Msg{command: "Whoosh"}

	// majority(nodeA)
	time.Sleep(10000 * time.Millisecond)
}

// // helper tells us how many of that index is in our matchIdx map
// func helper(cindex int, matchIdxMap map[string]int) int { // pass in 2
// 	count := 1
// 	for _, v := range matchIdxMap {
// 		if v == cindex {
// 			count++
// 		}
// 	}

// 	return count
// }

// func majority(n Node) int {
// 	matchIdxMap := make(map[string]int, 0)
// 	matchIdxMap["B"] = 1

// 	fmt.Println(matchIdxMap)

// 	// we count down from the len of logs (biggest possible index) to the commit index

// 	prevNodes := 0
// 	var curr int
// 	fmt.Println(n.logs, "n.logs")
// 	for idx := 1; idx > n.commitIndex; idx-- {

// 		fmt.Println(idx, "idx")
// 		count := helper(idx, matchIdxMap)
// 		if count > 0 {
// 			curr = count + 1 + prevNodes

// 			// if curr is majory return curr

// 			fmt.Println(curr, (len(n.peers)+1)/2)
// 			if curr > (len(n.peers)+1)/2 {
// 				return curr
// 			}

// 			prevNodes++
// 		}

// 	}

// 	fmt.Println(curr)
// 	return 0

// }
