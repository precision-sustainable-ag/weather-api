const fs = require('node:fs');
const path = require('node:path');
const { pipeline } = require('node:stream/promises');

const baseURL = 'https://www.ncei.noaa.gov/data/normals-annualseasonal/2006-2020/access/';
const dir = './NOAA_files';

async function get(url) {
  const response = await fetch(url);
  if (!response.ok) throw new Error('HTTP ' + response.status);
  return response;
}

async function main() {
  const html = await (await get(baseURL)).text();
  // NOAA directory listing uses plain station filenames in anchor tags.
  const anchors = /<a\b[^>]*?\shref\s*=\s*["'](?:\.\/)?([a-z0-9_-]+\.csv)["']/gi;
  const files = new Set(Array.from(html.matchAll(anchors), match => match[1]));
  if (!files.size) throw new Error('No CSV links found. Check the NOAA listing.');
  fs.mkdirSync(dir, { recursive: true });

  for (const file of files) {
    const target = path.join(dir, file);
    if (fs.existsSync(target)) continue;
    const temp = target + '.' + process.pid + '.part';
    try {
      console.log('Downloading ' + file);
      const response = await get(baseURL + file);
      await pipeline(response.body, fs.createWriteStream(temp));
      fs.renameSync(temp, target);
    } catch (error) {
      process.exitCode = 1;
      console.error(file, error.message);
      fs.rmSync(temp, { force: true });
    }
  }
  console.log(process.exitCode ? 'Some downloads failed.' : 'Download completed.');
}

main().catch(error => {
  console.error(error.message);
  process.exitCode = 1;
});
