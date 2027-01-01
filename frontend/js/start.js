// Starts the page. If one of its files does not arrive, for example on a train, nothing else would run. So this
// waits until the website answers again, and then loads the page once more.

const KEY = 'startsFailed';

try {
  await import('./app.js');
  sessionStorage.removeItem(KEY);
} catch {
  const failed = Number(sessionStorage.getItem(KEY)) + 1;
  sessionStorage.setItem(KEY, failed);
  let answers = false;
  while (!answers) {
    await new Promise((resolve) => setTimeout(resolve, Math.min(60, 2 ** failed) * 1000));
    answers = await fetch('js/app.js', { cache: 'no-store' }).then((r) => r.ok, () => false);
  }
  location.reload();
}
