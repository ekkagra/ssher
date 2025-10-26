package main

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"regexp"
	"slices"
	"sync/atomic"
	"time"

	"golang.org/x/crypto/ssh"
)

type PromptLevel int8

const (
	Unknown PromptLevel = iota - 1
	BMC
	Console
	User
	Root
)

func (p PromptLevel) String() string {
	switch p {
	case BMC:
		return "BMC"
	case Console:
		return "Console"
	case User:
		return "User"
	case Root:
		return "Root"

	default:
		return "Unknown"
	}
}

type PromptInfo interface {
	Name() string
	Level() PromptLevel
	Pattern() regexp.Regexp
	Enter(SendFunc, RecvFunc) error
	Exit(SendFunc, RecvFunc) error
}

type BasePrompt struct {
	name    string
	level   PromptLevel
	pattern regexp.Regexp
}

func (b *BasePrompt) Name() string {
	return b.name
}

func (b *BasePrompt) Level() PromptLevel {
	return b.level
}

func (b *BasePrompt) Pattern() regexp.Regexp {
	return b.pattern
}

type UserPrompt struct {
	BasePrompt
}

func NewUserPrompt() *UserPrompt {
	return &UserPrompt{
		BasePrompt: BasePrompt{
			name:    "linuxuser",
			level:   User,
			pattern: *regexp.MustCompile(`\S+:~\$`),
		},
	}
}

func (u *UserPrompt) Enter(send SendFunc, recv RecvFunc) error {
	return nil
}

func (u *UserPrompt) Exit(send SendFunc, recv RecvFunc) error {
	send("exit\n")
	return nil
}

type Config struct {
	Hostname string
	Port     uint16
	Username string
	Password string
}

type SSHConnector struct {
	log      *slog.Logger
	hostname string
	port     uint16
	username string
	password string

	isConnected *atomic.Bool
	client      *ssh.Client
	session     *ssh.Session
	stdinPipe   io.WriteCloser
	stdoutChan  chan string
	stdoutPipe  io.Reader
	promptMap   map[PromptLevel]PromptInfo
}

func NewSSHConnector(log *slog.Logger) *SSHConnector {
	isConnected := &atomic.Bool{}
	isConnected.Store(false)

	return &SSHConnector{
		log:         log,
		isConnected: isConnected,
		stdoutChan:  make(chan string, 1024),
		promptMap:   make(map[PromptLevel]PromptInfo),
	}
}

func (s *SSHConnector) LoadConfig(config *Config) {
	wasConnected := s.isConnected.Load()
	s.Close()
	s.hostname = config.Hostname
	s.port = config.Port
	s.username = config.Username
	s.password = config.Password
	if wasConnected {
		s.Connect()
	}
	s.promptMap[User] = NewUserPrompt()
}

func (s *SSHConnector) Connect() error {
	if s.isConnected.Load() {
		return nil
	}

	config := &ssh.ClientConfig{
		User: s.username,
		Auth: []ssh.AuthMethod{
			ssh.Password(s.password),
		},
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
	}

	var err error
	s.client, err = ssh.Dial("tcp", fmt.Sprintf("%s:%d", s.hostname, s.port), config)
	if err != nil {
		s.log.Error("Failed to dial", slog.Any("err", err))
	}

	s.session, err = s.client.NewSession()
	if err != nil {
		s.log.Error("Failed to create session: ", slog.Any("err", err))
		return err
	}
	s.log.Info("new session OK")

	modes := ssh.TerminalModes{
		ssh.ECHO:          0,     // disable echoing
		ssh.TTY_OP_ISPEED: 14400, // input speed = 14.4kbaud
		ssh.TTY_OP_OSPEED: 14400, // output speed = 14.4kbaud
	}
	if err := s.session.RequestPty("xterm-256color", 40, 160, modes); err != nil {
		s.log.Error("request for pseudo terminal failed: ", slog.Any("err", err))
		return err
	}
	s.log.Info("request Pty OK")

	s.stdinPipe, err = s.session.StdinPipe()
	if err != nil {
		s.log.Error("unable to get writer", slog.Any("err", err))
		return err
	}
	s.log.Info("get StdinPipe OK")

	s.stdoutPipe, err = s.session.StdoutPipe()
	if err != nil {
		s.log.Error("Unable to setup stdout for session: %v", slog.Any("err", err))
		return err
	}

	go func() {
		log := s.log.With("--thread--", "Reader")
		for {
			b := make([]byte, 4096)
			n, err := s.stdoutPipe.Read(b)
			if err != nil {
				log.Error("unable to Read from stdoutPipe", slog.Any("err", err))
				return
			} else {
				log.Info("read success", slog.Int("n", n))
			}
			s.stdoutChan <- string(b)
		}
	}()

	if err := s.session.Shell(); err != nil {
		s.log.Error("Failed to start shell: %v", slog.Any("err", err))
		return err
	}

	go func() {
		s.session.Wait()
	}()
	return err
}

func (s *SSHConnector) Close() error {
	var err error
	if s.session != nil {
		err = s.session.Close()
	}
	s.isConnected.Store(false)
	return err
}

type SendFunc func(string) error

func (s *SSHConnector) Send(text string) error {
	if s.stdinPipe == nil {
		return errors.New("stdin not set")
	}

	for len(text) > 0 {
		n, err := s.stdinPipe.Write([]byte(text))
		if err != nil {
			return err
		}
		text = text[n:]
	}
	return nil
}

type RecvFunc func([]regexp.Regexp, time.Duration) (string, int, error)

func (s *SSHConnector) Recv(prompts []regexp.Regexp, timeout time.Duration) (string, int, error) {
	timer := time.After(timeout)
	buffer := ""
	for {
		select {
		case <-timer:
			return buffer, -1, errors.New("timeout during Recv")
		case justRead := <-s.stdoutChan:
			buffer += justRead
			for idx, prompt := range prompts {
				if prompt.Match([]byte(buffer)) {
					return buffer, idx, nil
				}
			}
		}
	}
}

func (s *SSHConnector) Execute(cmd string, prompt regexp.Regexp, timeout time.Duration) (string, error) {
	s.Recv(nil, time.Millisecond*100)
	err := s.Send(cmd + "\n")
	if err != nil {
		s.log.Error("unable to write", slog.Any("err", err))
		return "", err
	} else {
		s.log.Info("write success", slog.Any("cmd", cmd))
	}

	buff, _, err := s.Recv([]regexp.Regexp{prompt}, time.Second*10)
	return buff, err
}

func (s *SSHConnector) DetectLevel() (PromptLevel, error) {
	s.Recv(nil, time.Millisecond*100)
	if err := s.Send("\n\n"); err != nil {
		return Unknown, err
	}

	prompts := slices.SortedFunc(
		maps.Values(s.promptMap),
		func(p1, p2 PromptInfo) int {
			r1 := p1.Pattern()
			r2 := p2.Pattern()
			return cmp.Compare(len(r1.String()), len(r2.String()))
		},
	)

	patterns := make([]regexp.Regexp, 0, len(prompts))
	for _, promptSys := range prompts {
		patterns = append(patterns, promptSys.Pattern())
	}

	_, idx, err := s.Recv(patterns, 5*time.Second)
	if err != nil {
		return Unknown, err
	}
	return prompts[idx].Level(), nil
}

func (s *SSHConnector) Navigate(targetLevel PromptLevel, triesLeft int) error {
	if triesLeft == 0 {
		return errors.New("unable to find prompt recursively")
	}

	currLevel, err := s.DetectLevel()
	if err != nil {
		return err
	}
	if currLevel == Unknown {
		return errors.New("unknown level")
	}

	if currLevel == targetLevel {
		return nil
	}

	newLevel := currLevel
	if currLevel < targetLevel {
		newLevel = currLevel + 1
	} else {
		newLevel = currLevel - 1
	}

	promptSys, ok := s.promptMap[newLevel]
	if !ok {
		return fmt.Errorf("unable to find prompt system. currLevel=%s, newLevel=%s", currLevel.String(), newLevel.String())
	}

	var changeLevelFunc func(SendFunc, RecvFunc) error
	if currLevel < targetLevel {
		changeLevelFunc = promptSys.Enter
	} else {
		changeLevelFunc = promptSys.Exit
	}

	if err := changeLevelFunc(s.Send, s.Recv); err != nil {
		return err
	}
	return s.Navigate(targetLevel, triesLeft-1)
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	log.Info("started")
	defer log.Info("finished")

	config := &Config{
		Hostname: "172.17.0.2",
		Port:     2222,
		Username: "linuxserver.io",
		Password: "",
	}

	conn := NewSSHConnector(log)
	conn.LoadConfig(config)
	conn.Connect()
	defer conn.Close()
	log.Info("connect OK")

	log.Info("Will issue command after 5 sec")
	time.Sleep(5 * time.Second)

	prompt := *regexp.MustCompile(`\S+:~\$`) // e2f0bd9b1c1c:~$

	level, err := conn.DetectLevel()
	log.Info("detected level", slog.Any("level", level.String()), slog.Any("err", err))

	err = conn.Navigate(User, 3)
	log.Info("navigated", slog.Any("err", err))

	for _, cmd := range []string{"whoami", "ls -lhatri"} {
		out, err := conn.Execute(cmd, prompt, time.Second*5)
		fmt.Println(out, err)
		time.Sleep(1 * time.Second)
	}

	log.Info("waiting for session finish")
	time.Sleep(time.Second * 10)
	conn.Close()
	time.Sleep(1 * time.Second)
}
