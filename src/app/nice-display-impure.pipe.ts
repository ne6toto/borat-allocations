import { Pipe, PipeTransform } from '@angular/core';

@Pipe({
  name: 'niceDisplayImpure',
  pure: false
})
export class NiceDisplayImpurePipe implements PipeTransform {
  transform(value: number[][]): string {
    return "[" + value.join("], [") + "]";

  }
}
