package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/orivstelq/ackferry"
)

const version = "0.1.0"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, "ackferry:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		usage()
		return errors.New("choose send, receive, or simulate")
	}
	switch args[0] {
	case "send":
		return send(ctx, args[1:])
	case "receive":
		return receive(ctx, args[1:])
	case "simulate":
		return simulate(ctx, args[1:])
	case "version", "--version":
		if len(args) != 1 {
			return errors.New("version takes no arguments")
		}
		_, err := fmt.Fprintln(os.Stdout, "ackferry", version)
		return err
	case "-h", "--help", "help":
		usage()
		return nil
	default:
		usage()
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `Usage:
  ackferry send     [-peer 127.0.0.1:7007] FILE [FILE ...]
  ackferry receive  [-bind 127.0.0.1:7007]  -out NEW_DIRECTORY
  ackferry simulate [-drop-every N]        FILE [FILE ...]
  ackferry version

Use -h after a command for its options.
`)
}

func transportFlags(fs *flag.FlagSet) *ackferry.Options {
	var opts ackferry.Options
	fs.BoolVar(&opts.AllowPrivate, "allow-private", false, "allow explicitly selected private addresses")
	fs.DurationVar(&opts.IdleTimeout, "idle", 30*time.Second, "per-endpoint no-progress timeout")
	fs.DurationVar(&opts.SessionTimeout, "timeout", 30*time.Minute, "per-endpoint session timeout")
	fs.IntVar(&opts.Retries, "retries", 9, "retransmissions per outstanding frame (1..32)")
	return &opts
}

func bindUDP(value string, allowPrivate bool) (*net.UDPConn, error) {
	addr, err := netip.ParseAddrPort(value)
	if err != nil {
		return nil, fmt.Errorf("bind address must be a literal IP and port: %w", err)
	}
	ip := addr.Addr().Unmap()
	if ip.Zone() != "" || !(ip.IsLoopback() || (allowPrivate && ip.IsPrivate())) {
		return nil, errors.New("bind address must be loopback or an explicitly enabled private address")
	}
	return net.ListenUDP("udp", net.UDPAddrFromAddrPort(netip.AddrPortFrom(ip, addr.Port())))
}

func send(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("ackferry send", flag.ContinueOnError)
	peer := flags.String("peer", "127.0.0.1:7007", "receiver's literal address and port")
	bind := flags.String("bind", "127.0.0.1:0", "local literal address and port")
	opts := transportFlags(flags)
	if err := flags.Parse(args); err != nil {
		return err
	}
	remote, err := netip.ParseAddrPort(*peer)
	if err != nil {
		return fmt.Errorf("peer must be a literal IP and port: %w", err)
	}
	readers, closeInputs, err := openInputs(flags.Args())
	if err != nil {
		return err
	}
	defer closeInputs()
	socket, err := bindUDP(*bind, opts.AllowPrivate)
	if err != nil {
		return err
	}
	defer socket.Close()
	stats, transferErr := ackferry.Send(ctx, socket, remote, readers, *opts)
	return report(stats, transferErr)
}

func receive(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("ackferry receive", flag.ContinueOnError)
	bind := flags.String("bind", "127.0.0.1:7007", "local literal address and port")
	out := flags.String("out", "", "directory to create for ordered streams and their manifest")
	opts := transportFlags(flags)
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *out == "" || flags.NArg() != 0 {
		return errors.New("receive requires -out NEW_DIRECTORY")
	}
	if _, err := os.Lstat(*out); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			return errors.New("output directory path already exists")
		}
		return err
	}
	socket, err := bindUDP(*bind, opts.AllowPrivate)
	if err != nil {
		return err
	}
	defer socket.Close()
	fmt.Fprintf(os.Stderr, "Listening on %s\n", socket.LocalAddr())
	output := &stagedOutput{path: *out}
	stats, transferErr := ackferry.Receive(ctx, socket, output.sinks, *opts)
	return report(stats, errors.Join(transferErr, output.cleanup()))
}

func simulate(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("ackferry simulate", flag.ContinueOnError)
	var p ackferry.Profile
	flags.DurationVar(&p.Delay, "delay", 8*time.Millisecond, "one-way virtual propagation delay")
	flags.Uint64Var(&p.SenderToReceiver.DropEvery, "drop-every", 0, "discard every Nth outgoing datagram")
	flags.Uint64Var(&p.SenderToReceiver.DuplicateEvery, "duplicate-every", 0, "duplicate every Nth outgoing datagram")
	flags.Uint64Var(&p.SenderToReceiver.ReorderEvery, "delay-every", 0, "delay every Nth outgoing datagram")
	flags.Uint64Var(&p.ReceiverToSender.DropEvery, "return-drop-every", 0, "discard every Nth returning datagram")
	flags.Uint64Var(&p.ReceiverToSender.DuplicateEvery, "return-duplicate-every", 0, "duplicate every Nth returning datagram")
	flags.Uint64Var(&p.ReceiverToSender.ReorderEvery, "return-delay-every", 0, "delay every Nth returning datagram")
	if err := flags.Parse(args); err != nil {
		return err
	}
	readers, closeInputs, err := openInputs(flags.Args())
	if err != nil {
		return err
	}
	defer closeInputs()
	sinks := func(count int) ([]io.Writer, func([]ackferry.StreamStats) error, error) {
		writers := make([]io.Writer, count)
		for i := range writers {
			writers[i] = io.Discard
		}
		return writers, nil, nil
	}
	stats, transferErr := ackferry.Simulate(ctx, readers, sinks, ackferry.Options{}, p)
	return report(stats, transferErr)
}

func openInputs(paths []string) ([]io.Reader, func(), error) {
	if len(paths) == 0 || len(paths) > ackferry.MaxStreams {
		return nil, nil, fmt.Errorf("give 1..%d input files", ackferry.MaxStreams)
	}
	files := make([]*os.File, 0, len(paths))
	readers := make([]io.Reader, 0, len(paths))
	closeAll := func() {
		for _, file := range files {
			file.Close()
		}
	}
	for _, path := range paths {
		info, err := os.Stat(path)
		if err != nil {
			closeAll()
			return nil, nil, err
		}
		if !info.Mode().IsRegular() || info.Size() > ackferry.MaxStreamBytes {
			closeAll()
			return nil, nil, fmt.Errorf("%q must be a regular file of at most one GiB", path)
		}
		file, err := os.Open(path)
		if err != nil {
			closeAll()
			return nil, nil, err
		}
		info, err = file.Stat()
		if err != nil || !info.Mode().IsRegular() || info.Size() > ackferry.MaxStreamBytes {
			file.Close()
			closeAll()
			return nil, nil, errors.Join(fmt.Errorf("invalid regular file %q after opening", path), err)
		}
		files, readers = append(files, file), append(readers, file)
	}
	return readers, closeAll, nil
}

func report(value any, transferErr error) error {
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return errors.Join(transferErr, encoder.Encode(value))
}
