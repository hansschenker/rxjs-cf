// CF-16 · Run with Node.js 22+ and RxJS 7.8.2
// node examples/CF-16-Whispering-Game.mjs
import { fileURLToPath } from 'node:url'
import { map, of, pipe } from 'rxjs'

export const original = 'The baker ordered twelve rolls.'

// Each person knows only the sentence just heard. These are scripted
// substitutions for one round, so we can reproduce the joke exactly.
export const mishearRolls = story => story.replace('rolls', 'trolls')
export const repairOrder = story => story.replace('ordered twelve trolls', 'hired twelve trolls')
export const mishearHired = story => story.replace('hired', 'fired')
export const retell = story => story.replace(
  'The baker fired twelve trolls.',
  'Twelve unemployed trolls are looking for work.',
)

// From either end of the row, the four Whisperers act as one operator.
export const passItOn = pipe(
  map(mishearRolls),
  map(repairOrder),
  map(mishearHired),
  map(retell),
)

// The last listener chooses how to tell the story in public.
const headline = story => story.replace(
  'Twelve unemployed trolls are looking for work.',
  'We have an unemployment problem in the troll community!',
)

export const play = speak => of(original).pipe(passItOn).subscribe({
  next: story => speak('Final participant', headline(story)),
  complete: () => speak('Starter', original),
})

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  play((speaker, story) => console.log(speaker + ' — ' + story))
}
