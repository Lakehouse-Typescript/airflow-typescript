export function keepEventLoopAliveForTest() {
  const timer = setInterval(() => {}, 60_000);
  return () => clearInterval(timer);
}
